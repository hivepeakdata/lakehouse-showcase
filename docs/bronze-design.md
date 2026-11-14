# Bronze design (PySpark → Iceberg)

Status: complete. All decisions made (owner, 2026-11-13; listed at the end; D6 corrected in
slice 4); slices 1-4 built (see "As built").
Depends on: [S3 landing design](s3-landing-design.md) (complete), ADR 0008 (corruption at
arrival), ADRs 0010-0012 (buckets, upload order, disposable infrastructure)

## Purpose

Turn the landing files into Iceberg tables that keep every row exactly as it arrived, with a
record of where and when it came from. Bronze is the pipeline's memory: silver can be rebuilt
from it at any time, so bronze never cleans, deduplicates or interprets.

This phase adds the Iceberg warehouse bucket, the Glue database, the bronze job and its role. It
does not build silver or gold (dbt), Airflow, or engine access for Snowflake, Databricks and
MotherDuck; it is written so each of those can be added without changing bronze.

## What exists today

- Landing: `s3://lhs-<acct>-landing/expense_product/<table>/dt=YYYY-MM-DD/part-NNNNN.parquet`
  for 8 tables (merchants, business_entities, accounts, users, account_user_memberships,
  budgets, cards, transactions). At scale 0.1 to 2026-11-01: ~9.4k files, 301 MB, 1.63M
  transaction rows. Files are small (transactions average ~100 KiB, one file per day).
- Every row carries `_op` (`insert`/`update`), `_extracted_at` and `_batch_id`.
- What bronze has to survive (ADR 0008): updates before their inserts, rows whose parents
  haven't landed, exact duplicates within and across days, late rows under the arrival day's
  `dt=`, nulls and whitespace/case noise, and `transactions.merchant_name` renamed to
  `merchant_descriptor` in files from 2024-07-01.
- `scripts/sim_run.sh day D` replaces only the `dt=D` folder of each table and runs before any
  reader (ADR 0011), so a landing day is complete and final once the upload step succeeds, and a
  rerun of day D can replace it.

## Proposed architecture

```
  lhs-<acct>-landing                 bronze job (D1)                 lhs-<acct>-lakehouse
  expense_product/<table>/dt=D/  ──► read one day (or all, for  ──► warehouse/lhs_bronze.db/<table>/
                                     the backfill), add lineage,     Iceberg data + metadata
                                     overwrite partition D            │
                                         │                            │
                                         └── Glue Data Catalog ◄──────┘
                                             database lhs_bronze, one table per landing table
```

One bronze table per landing table, same name, in a Glue database `lhs_bronze` (silver and gold
get `lhs_silver` and `lhs_gold` later). Data and metadata live under
`s3://lhs-<acct>-lakehouse/warehouse/`.

## Decisions

### D1. Where Spark runs

| Option | For | Against |
|---|---|---|
| **A. AWS Glue jobs (Glue 6.0: Spark 4.1, Python 3.13, Iceberg 1.11)** | Serverless, nothing to start or stop; Iceberg and the Glue catalog built in (`--datalake-formats iceberg`); billed per second while the job runs; a Terraform resource (`aws_glue_job`) and an Airflow operator | Glue-specific job arguments; slower start than a running cluster; local runs need the Glue Docker image or plain PySpark |
| B. EMR Serverless | Plain open-source Spark, more knobs (worker sizes, pre-initialised capacity); per-second billing, 1-minute minimum | An application to manage as well as jobs; Iceberg jars and catalog settings are yours to wire |
| C. PySpark on the laptop, writing to S3 | Free compute, fastest loop | Not "on AWS"; Airflow in AWS couldn't run it; credentials and jars on a laptop |
| D. Databricks jobs | Strong Spark story | A second platform to pay for before the engine-access phase; bronze would no longer be engine-neutral |

**Decided (owner, 2026-11-13): A, Glue 6.0, and the same job code runs under plain local
PySpark for development and tests.** The job is a small Python package with no Glue-only APIs
(`awsglue` contexts, DynamicFrames): it takes a `SparkSession` and a date. Glue only supplies
the session and the catalog. That keeps an exit to EMR Serverless open (one entry-point file),
and tests stay local and network-free. ADR 0013.

- **Local versions match Glue 6.0:** `pyspark` 4.1 on Python 3.13, with the Iceberg 1.11 Spark
  runtime, so local tests exercise the same engine as the cloud run.
- **Spark 4 turns ANSI SQL mode on by default:** a bad cast fails instead of returning null.
  Bronze barely casts; silver will have to cast deliberately.
- **Fallback:** if slice 1 hits a Spark 4.1 or Iceberg 1.11 problem, Glue 5.1 (Spark 3.5,
  Python 3.11, Iceberg 1.10) costs a version pin, not a rewrite.
- EMR Serverless was the close second: plain open-source Spark and finer worker sizes, but an
  application to manage, and job runs that are API calls rather than Terraform resources.

### D2. Catalog and table storage

- **A. Glue Data Catalog + a general-purpose bucket (the plan so far).** Widest engine support:
  Snowflake, Databricks and DuckDB/MotherDuck all read Glue-catalogued Iceberg (directly or via
  the Glue Iceberg REST endpoint), and so do the candidate dbt engines (Athena, Glue, Spark).
  Maintenance (compaction, snapshot expiry, orphan files) is ours to run.
- **B. S3 Tables (table buckets).** Checked against the AWS docs on 2026-11-13:
  - AWS runs maintenance: compaction (target 512 MB by default), snapshot expiry (keep at least
    1, expire after 120 hours by default) and unreferenced-file removal (after 3 days).
  - IAM can name individual tables (`s3tables:*` actions on table ARNs).
  - Object access is limited to `GetObject`, `HeadObject`, `PutObject` and multipart uploads:
    no `ListObjects` or `DeleteObject`, so the Iceberg files can't be browsed with `aws s3 ls`.
  - Athena and the Glue catalog see table buckets only after the per-region analytics
    integration, which creates the `S3TablesRoleForLakeFormation` service role, registers every
    table bucket in the region as a Lake Formation data location and adds an `s3tablescatalog`
    to the Glue catalog. Access can then be granted with IAM; done from code, its steps are
    ours to script.
  - A table bucket can't be deleted until all its namespaces and tables are. Spark creates the
    tables, not Terraform, so `terraform destroy` would need a cleanup step first.

**Decided (owner, 2026-11-13): A**, as the landing design anticipated.

- **Teardown stays one command.** ADR 0012 relies on `destroy` and `apply` being complete and
  cheap; `force_destroy` on a general-purpose bucket does that (shown in the landing slice 4
  drill). A table bucket would need a pre-destroy script, plus Terraform for the region-wide
  analytics integration.
- **dbt's engine stays open.** Every candidate reads Glue-catalogued Iceberg in a plain bucket.
- **Maintenance is worth showing.** Compaction and snapshot expiry are the Iceberg questions
  interviewers ask; slice 4 runs them and measures the file count before and after.
- **The files can be shown.** `aws s3 ls` on a table's prefix shows Iceberg's metadata,
  manifests and data files.
- **What B would have given:** IAM per table, which would make the engine-access roles neater.
  Managed maintenance turned out not to be B's alone: the Glue Data Catalog runs the same
  optimizers (compaction, snapshot retention, orphan file deletion) for Iceberg tables in a
  general-purpose bucket, per table or catalog-wide (checked 2026-11-13; see D6). Reason to
  revisit: the engine-access phase needing per-table grants. Moving means rewriting the tables,
  which can always be rebuilt from landing.

### D3. What a bronze row looks like

**Decided (owner, 2026-11-13).**

- **Every landing column, with the landing types, unchanged:** no trimming, no casing, no type
  fixes, no deduplication. Landing parquet is already typed (ids as strings, money as
  `decimal(18,2)`, timestamps as UTC microseconds, `transaction_date` as a date), and the
  corruptions damage values within their type, so nothing forces strings. D5 makes a type change
  fail the run on purpose.
- **Alternative: every column as a string**, a common bronze pattern that survives any upstream
  type change. It would move all casting into silver, where Spark 4's ANSI mode makes a bad cast
  fail anyway, and this source doesn't change types.
- **Lineage columns added by the job:**
  - `_landing_date` (date, from the `dt=` folder): the day the row arrived. Not the event date:
    late rows (ADR 0008) arrive days after `created_at`.
  - `_source_file` (string, the S3 key, from `input_file_name()`).
  - `_ingested_at` (timestamp, when the bronze run wrote it).
  - `_run_id` (string, the Glue job run id; `local` in tests), so "which run wrote these rows?"
    is one query.
  - `_ingested_at` and `_run_id` describe the pipeline run, not the data, and are the only
    columns not reproducible from the seed. Comparisons (reruns, the teardown drill) leave them
    out.
- **The rename keeps both columns.** `transactions` gets `merchant_name` and
  `merchant_descriptor`, each null where the file didn't have it. Silver coalesces them. The
  alternative, renaming in bronze, would be the first interpretation of the data in bronze and
  would hide the date of the upstream change; keeping both means bronze answers "what did
  upstream send?"

### D4. Partitioning and idempotent reruns

**Decided (owner, 2026-11-13).**

- **Partition every bronze table by `_landing_date`** (identity transform), including the
  sparse ones: tables land only on days they changed (scale 0.1: `transactions` on 2,482 days,
  `accounts` 1,100, `merchants` 6). A daily partition is exactly the unit of a rerun, so an
  overwrite touches only that day's files. Monthly partitions for small tables would make each
  daily rerun rewrite a month of files and add a second rule; the small files are what the
  slice 4 maintenance job compacts.
- **A daily run replaces day D by condition:**
  `df.writeTo(t).overwrite(col("_landing_date") == D)`. Iceberg deletes every row of day D and
  adds the new rows in one commit, even when there are no new rows. **The job runs this for
  every table, whether or not the table has a `dt=D` folder.** This mirrors ADR 0011 (landing
  replaces the `dt=D` folder, and `sim_run.sh` empties an S3 `dt=D` prefix the rerun no longer
  writes), so rerunning day D gives the same rows, never twice the rows and never stale ones.
- **Not `overwritePartitions()`**, which the first draft proposed: it replaces only the
  partitions present in the new rows, so a rerun that leaves a table with no rows for day D
  would keep the old rows. Given how many days most tables skip, that case is common.
- **The backfill replaces each whole table:** `overwrite(lit(True))`, one commit per table,
  mirroring `sim backfill` wiping everything. Not `createOrReplace()`, which starts a new table
  history and drops the old snapshots (and time travel to them).
- **Downstream tracks progress by `_landing_date`, not by snapshot.** An overwrite commit is not
  an append, and Iceberg's incremental reads (changes between two snapshot ids) handle append
  snapshots only. Silver keeps a `_landing_date` watermark and reads the days after it, which
  also picks up late rows naturally.
- **One run at a time, and an overlap fails instead of overwriting.** Airflow will run with
  `max_active_runs=1`, the same rule as `sim_run.sh`. (Corrected after slice 3: the first
  version said Iceberg would reject one of two concurrent commits. It doesn't by default: it
  retries the losing commit without checking what the winner wrote, so the last writer wins,
  and a backfill that listed landing before a `day D` commit would erase D without an error.)
  Every overwrite therefore uses serializable isolation, validated from the table's snapshot
  at the start of the run (`validate-from-snapshot-id`): a run fails if another committed rows
  matching its filter in the meantime. Runs for different days don't conflict. The Glue limit
  of one concurrent run per job doesn't cover a day and a backfill at once; this does.
- **Alternatives:** plain `append` (a rerun doubles the day; bronze would then need its own
  dedupe, which is silver's job); `MERGE` on a row hash (an expensive way to get what an
  overwrite gives for free, and it would silently drop the exact duplicates ADR 0008 put there
  on purpose); event-date partitioning (`days(created_at)`), which suits queries by business
  date: silver's concern, not bronze's.
- [ADR 0014](adr/0014-bronze-is-raw-partitioned-by-landing-day-and-replaced-per-day.md) covers
  D3 and D4.

### D5. Schema: from the spec, and strict

**Decided (owner, 2026-11-13).**

- **One copy of the spec.** Terraform uploads the repo's `simulator/config/platforms.yml` to
  `s3://lhs-<acct>-ops/jobs/`, and the job takes its path as an argument; local tests read the
  repo file. A spec change shows in `terraform plan` (the object's checksum changes).
- **Strict per file and landing day:** a file's columns must match the spec's for that table on
  its landing day exactly: names and types, data and metadata columns. `transactions` files
  before 2024-07-01 must have `merchant_name`, files from then on `merchant_descriptor` (the
  simulator applies the rename by arrival day, ADR 0008). An extra column, a missing column or
  a different type fails the run. The check reads parquet footers only, so it is cheap even for
  the backfill's ~9.4k files.
- **No non-null constraints in bronze.** Every bronze column is optional: the simulator injects
  nulls on purpose, even into columns that are keys in the spec. Silver enforces non-null;
  otherwise bronze would reject exactly the rows silver exists to fix.
- **Schema changes happen through the spec:** a spec change, a commit and an ADR, never a
  silent table change. That is the "data contract" story of phase 3, early.
- **Alternative:** Iceberg schema evolution on write (`mergeSchema`). More forgiving, but an
  upstream surprise would quietly change every downstream table.

### D6. Backfill, maintenance and table format

**Decided (owner, 2026-11-13).**

- **Backfill is one bulk run** over all of landing (~2,500 landing days per table from 2020),
  one commit per table (`overwrite(lit(True))`, D4), then daily runs. One job run per historical
  day would be ~20k tiny Spark jobs.
- **Iceberg format version 2, set explicitly** on every table (v3 is new in Glue 6.0; stay on v2
  until each query engine is confirmed to read v3), zstd parquet, target file size left at the
  default.
- **Our own maintenance job**, `lhs-bronze-maintenance` (a third Glue job, same code package),
  running Iceberg's procedures:
  - `rewrite_data_files` on partitions older than 7 days (landing files are ~100 KiB, and
    daily partitions stay small in bronze too);
  - `expire_snapshots` older than 7 days, so a week of time travel remains (snapshot expiry
    also bounds the lakehouse bucket's size, which ADR 0012 relies on with S3 versioning off);
  - `remove_orphan_files` older than 3 days, so it never deletes a file a running job is still
    writing.
  It runs after the backfill and then monthly (from Airflow later).
- **Corrected in slice 4 (owner, 2026-11-13): compaction has nothing to do in bronze** (recorded
  as an amendment to [ADR 0014](adr/0014-bronze-is-raw-partitioned-by-landing-day-and-replaced-per-day.md)). Measured
  on the real tables: every partition holds exactly one data file (`transactions`: 2,482
  partitions, 2,482 files of ~67 KiB), because each run writes one file per landing day (the
  hash distribution in slice 1) and a rerun replaces it. Iceberg compaction only merges files
  within a partition, so `rewrite_data_files` finds nothing, and "the file count drops" could
  never be met with daily partitions. Bronze's small-file cost is the partition count, the
  price D4 accepted for one-commit daily replaces; silver, partitioned differently, is where
  compaction will matter. The job keeps `rewrite_data_files` (with `min-input-files` 2) for a
  day that does arrive in several files, and adds `rewrite_manifests`, since every commit adds
  manifests. Monthly partitions were rejected again: replacing one day inside a month partition
  is no longer a whole-file overwrite in one commit (ADR 0014).
- **Retention is measured from the wall clock, so it can be overridden per run**
  (`--snapshot-days`, `--orphan-days`, `--compact-after-days`; defaults 7, 3 and 7). Everything
  in a fresh table is new, so a run with the defaults deletes nothing; slice 4's demonstration
  run uses `--snapshot-days 0` (the newest snapshot is always kept). Orphan removal can't go
  under a day, so it never deletes a file a running job has just written.
- **The job fails if maintenance changed the data:** it takes each table's row count and a
  checksum over the data columns (everything but `_ingested_at` and `_run_id`) before and
  after.
- **Why not Glue's managed table optimizers** (the same three operations, run by AWS): they are
  configured per table, and the tables exist only after the first job run, so the set-up would
  sit outside Terraform (or catalog-wide through `UpdateCatalog`). Their timing is AWS's, which
  makes the teardown drill's before/after measurement unreliable. Our own job keeps everything
  in Terraform and gives measurable results; it is also what interviewers ask about. In
  production, managed optimizers are the choice to switch to.

### D7. IAM, logging and shipping the code

**Decided (owner, 2026-11-13).**

- **`lhs-bronze` role**, trusted by `glue.amazonaws.com` with an `aws:SourceAccount` condition
  (whether Glue also supports `aws:SourceArn` for job roles is checked in slice 2). It is used
  by all three bronze jobs and can:
  - landing: `GetObject`, and `ListBucket` limited to the `expense_product/` prefix;
  - lakehouse: get, put and delete objects under `warehouse/lhs_bronze.db/`, with a matching
    `ListBucket` (delete is needed by snapshot expiry and orphan file removal);
  - ops: `GetObject` under `jobs/`;
  - Glue catalog: `GetDatabase` and get, create, update and delete table, on the catalog,
    `lhs_bronze` and `lhs_bronze/*` only;
  - CloudWatch Logs: write to its own log group only.
  - Nothing on truth (ADR 0010).
- **A log group owned by Terraform:** `/lhs/glue/bronze`, 14-day retention, set on each job with
  `--continuous-log-logGroup` (as built: Glue 5.0 replaced that argument with
  `--custom-logGroup-prefix`, which writes to `<prefix>/error` and `<prefix>/output`; see slice 2). Glue's default groups (`/aws-glue/jobs/logs-v2`,
  `/aws-glue/jobs/output`) aren't created by Terraform, so they would survive every `destroy`
  and keep logs forever. The AWS page found for this parameter covers Glue 4.0 and earlier;
  slice 2 confirms it on Glue 6.0.
- **Code:** `spark/` as a uv project like the simulator (`src/lhs_bronze/`, `tests/`).
  Terraform zips `spark/src/lhs_bronze` itself (an `archive_file` data source), uploads the zip
  and a short entry-point script to `s3://lhs-<acct>-ops/jobs/`, and passes the zip with
  `--extra-py-files`. A wheel would need a build step before every `apply`, and the wheel isn't
  in git, so `apply` from a fresh checkout would fail; the zip keeps `apply` alone sufficient
  (ADR 0012). The one dependency is PyYAML, for the spec: slice 2 checks that Glue 6.0 ships it,
  else `--additional-python-modules pyyaml`.
- **Tests:** local PySpark with a Hadoop-type Iceberg catalog in a temp directory, against a
  scale 0.01 landing tree. The Iceberg Spark runtime jar must not be downloaded during tests
  (CLAUDE.md: no network), so it is fetched once by a setup command and cached; to be settled
  in slice 1.

## Terraform

All in `terraform/lakehouse` (disposable, ADR 0012):

- `lhs-<acct>-lakehouse` bucket from the same `local.zones` map (same settings as landing:
  SSE-S3, no versioning, `force_destroy`, TLS-only policy).
- `aws_glue_catalog_database.bronze` (`lhs_bronze`). Tables are created by the job, not by
  Terraform: Iceberg owns their metadata, and Terraform would fight every commit.
- `lhs-bronze` role and policy, the `/lhs/glue/bronze` log group (14 days), the code zip (from
  `archive_file`), the entry-point script and `platforms.yml` as objects under `ops/jobs/`, and
  three `aws_glue_job`s: `lhs-bronze-day`, `lhs-bronze-backfill` and `lhs-bronze-maintenance`
  (same code, different arguments, worker counts and timeouts).
- `destroy` takes the Glue tables with the database. A rebuild is `apply`, the simulator upload,
  then the bronze backfill (and maintenance; checked in the slice 4 drill).

## Cost

Glue bills per DPU-hour, per second, with a minimum per run (check the current Glue 6.0 price
before slice 3; it was cut 30% from earlier versions). A daily run at scale 0.1 is about a minute
of the smallest worker setup: cents per day. The backfill at scale 0.1 is a few minutes; at
scale 1, perhaps tens of minutes. Glue Data Catalog storage is free under a million objects.
The budget alarm (`lhs-monthly-cost`, $25) stays the backstop; jobs get a timeout.

## Build slices

| Slice | Scope | Done when |
|---|---|---|
| 1 | `spark/` project: the bronze job (day and backfill) running under local PySpark against a local landing tree and a local Iceberg catalog; tests | For a scale 0.01 landing tree: row counts per table and day equal landing's; `day D` run twice gives the same rows (ignoring `_ingested_at` and `_run_id`); rerunning `day D` after its landing folder for a table is removed leaves no rows for that table and day; duplicates and late rows are kept; `transactions` has both merchant columns with the right nulls; an unexpected, missing or retyped column fails the run, and a `transactions` file with the wrong merchant column for its landing day fails it too; null keys are kept; tests pass with no network |
| 2 | Terraform: lakehouse bucket, `lhs_bronze`, `lhs-bronze` role, log group, job objects (code zip, entry point, spec), the day and backfill Glue jobs (maintenance arrives in slice 4) | `plan` empty after apply; a trivial job run logs to `/lhs/glue/bronze` and imports PyYAML (confirming both slice 2 checks in D7); the role can read landing and write only under `lhs_bronze.db/`, and can't read truth; the IAM policy names its buckets and catalog resources (no `*` on data actions) |
| 3 | Run in AWS: upload scale 0.1 landing, bronze backfill, then `day` for the next two days (simulator upload, then bronze) | Row counts per table and `_landing_date` in bronze equal the landing files'; rerunning a day's job leaves the counts unchanged; the tables show in the Glue catalog |
| 4 | The maintenance job (code, local test, run in AWS) and the teardown drill | After maintenance, row counts and a checksum over the data columns are unchanged, files only old snapshots used are deleted and manifests don't increase (corrected from "the file count drops after compaction"; see D6); locally, a day split into several files is compacted to one; `destroy`, `apply`, upload and backfill give the same bronze rows (data columns) as before |

## As built: slice 1 (2026-11-13)

`spark/` (uv project `lhs-bronze`, Python 3.13, `pyspark==4.1.1` as a dev dependency since Glue
supplies Spark; runtime dependencies PyYAML and pyarrow).

- **Modules:** `spec.py` reads tables, metadata columns and the rename from `platforms.yml`
  with PyYAML alone (no simulator code in the job); `landing.py` lists landing files on disk or
  S3 (pyarrow filesystems) and checks every footer, 32 at a time; `bronze.py` has `run_day` and
  `run_backfill`; `session.py` builds a local session with an `lhs` Iceberg catalog of type
  `hadoop`; `cli.py` runs `bronze day|backfill` locally.
- **Every table's files are checked before any table is written**, so a schema mismatch fails
  the run with nothing half written. An existing table whose columns differ from the spec is
  refused (a migration is deliberate, never automatic).
- **Write layout (not in the design):** each table is created with
  `WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY _landing_date` (hash distribution by
  partition, sorted within each task). The first scale 0.1 backfill ran out of memory: with no
  ordering, Iceberg uses its fanout writer, one open parquet file per partition in a task, and
  ~2,500 landing days went through few tasks. Hash distribution alone wasn't enough (still
  fanout); `WRITE ORDERED BY` fixed it but switched the table to range distribution. With
  partition distribution and a local sort, Iceberg uses its clustered writer: one open file at a
  time, and one file per landing day per write.
- **Test data differs from the plan:** a scale 0.05 landing tree from 2024-01-01 to 2024-07-10
  (about 10 s, ~500 files), not scale 0.01. `--start` makes the world start empty, so a short
  window at 0.01 had no accounts (only six days of merchants), and the full history at 0.01 took
  62 s. The six-month window gives every table rows and spans the 2024-07-01 rename.
- **Iceberg jar:** `spark/scripts/fetch_jars.sh` downloads `iceberg-spark-runtime-4.1_2.13`
  1.11.0 from Maven Central once and checks its SHA-1, into the gitignored `spark/.jars/`.
  Java 17 comes from Homebrew (`openjdk@17`, keg-only); tests set `JAVA_HOME` to it when unset.
- **Done-when, checked 2026-11-13:** 24 tests pass in about 37 s (most of it the one-off
  landing generation, Spark start-up and one shared backfill; no test call takes over 5 s):
  - row counts per table and landing day equal landing's;
  - `day D` twice gives the same rows (ignoring `_ingested_at` and `_run_id`), and the same rows
    as the backfill for that day;
  - removing a table's `dt=D` folder and rerunning `day D` leaves no rows for that table and
    day, other tables untouched;
  - exact duplicates and late rows are kept (late rows: as many as in landing);
  - `transactions` has both merchant columns, null where the file lacked one, with landing's
    null counts; null `merchant_id`s are kept;
  - an extra, missing or retyped column, and a post-rename file under a pre-rename day, fail
    the check; a mismatch in one table means no table is written;
  - tables are format version 2, partitioned by `_landing_date`, with the write layout above.
- **Scale 0.1, locally (2 cores, 1 GB heap):** a backfill of the full landing tree (9.4k files,
  1.64M transaction rows) took 116 s; bronze row counts per table and landing day equal
  landing's for all 8 tables; one file per table and landing day (265 MB in all, against
  landing's 301 MB); a following `day 2026-11-03` took 6 s.

## As built: slice 2 (2026-11-13)

`terraform/lakehouse`: `glue.tf` (new), additions to `s3.tf`, `iam.tf`, `versions.tf` and
`outputs.tf`; `spark/glue/bronze_entry.py` (new).

- **Applied:** 36 resources (the landing stack, torn down on 2026-11-12, plus bronze): the
  `lakehouse` bucket (same settings as the other zones, from the same `local.zones` map); the
  `lhs_bronze` Glue database with its location set to `warehouse/lhs_bronze.db/`; the
  `lhs-bronze` role and policy; log groups `/lhs/glue/bronze/error` and `/output` (14 days); the
  code zip, entry-point script and `platforms.yml` under `ops/jobs/bronze/`; and the jobs
  `lhs-bronze-day` (2 G.1X workers, 20-minute timeout) and `lhs-bronze-backfill` (4 workers,
  60 minutes), Glue 6.0, one concurrent run each, no retries, bookmarks off explicitly (added
  after slice 3; they were off by default). The role can create and update tables in
  `lhs_bronze` but not delete them (`glue:DeleteTable` removed after slice 3: nothing drops a
  bronze table).
- **Iceberg on Glue:** `--datalake-formats iceberg` and one chained `--conf` that sets the
  Iceberg extensions and the `lhs` catalog (`GlueCatalog`, `S3FileIO`, warehouse
  `s3://lhs-<acct>-lakehouse/warehouse`) and the session time zone (UTC). The entry script
  parses only its own arguments with `argparse`, no `awsglue`, and uses Glue's `--JOB_RUN_ID` as
  `_run_id`.
- **Differences from the design:**
  - **Logging:** Glue 5.0 deprecated `--continuous-log-logGroup`; the jobs use
    `--custom-logGroup-prefix /lhs/glue/bronze`, so Terraform owns two groups, `.../error` and
    `.../output`. The smoke run wrote only there; no `/aws-glue/jobs/*` group was created.
  - **No extra Python modules:** Glue 6.0 ships PyYAML 6.0.3 and pyarrow 23.0.1.
  - **Two jobs, not three:** `lhs-bronze-maintenance` is added in slice 4 with its code, so no
    job exists that can't run.
  - **The S3 region is passed in.** Without it, pyarrow looks a bucket's region up with a
    request that needs `s3:ListBucket` on the whole bucket, which the role has only on
    prefixes. `Landing.open` and `load_spec` take a `region`.
  - **Paths:** tables live under `warehouse/lhs_bronze.db/` (the database's name), not
    `bronze.db/`.
  - **Trust:** `aws:SourceAccount` and `aws:SourceArn` (`job/lhs-bronze-*`); AWS documents both
    for Glue job roles.
  - **Landing is listable whole** (no prefix condition): it holds only landing data, and
    Spark's S3 client lists folders. The lakehouse listing keeps its prefix condition.
- **The code zip is deterministic:** `archive_file` stamps a fixed time on every entry, so
  rebuilding gives the same bytes (checked) and the plan stays empty.
- **Done-when, checked 2026-11-13:**
  - `plan` is empty right after apply.
  - IAM policy simulation of `lhs-bronze` (with `aws:RequestedRegion=us-west-2`, else the
    region SCP denies everything): allowed to read landing, write and delete under
    `lhs_bronze.db/`, read `ops/jobs/bronze/`, create tables in `lhs_bronze`; denied writing
    landing, writing under another database's prefix, reading truth or listing it, reading
    `ops/state/`, creating tables in or creating another database, deleting a bucket.
  - A smoke run of `lhs-bronze-day` for 2026-11-02 against the empty landing bucket succeeded
    in 89 s: it logged to `/lhs/glue/bronze/output` and `/error`, imported `lhs_bronze` (and
    so PyYAML and pyarrow), and created the 8 bronze tables as Iceberg tables in `lhs_bronze`
    (format version 2, partitioned by `_landing_date`, hash distribution with the
    `_landing_date` sort order, every column optional), with metadata files only.

## As built: slice 3 (2026-11-13)

Scale 0.1 in AWS: `sim_run.sh backfill --scale 0.1 --as-of 2026-11-01`, the
`lhs-bronze-backfill` job, then `sim_run.sh day D` and `lhs-bronze-day` for 2026-11-02 and
2026-11-03.

- **A check tool (not in the design):** `bronze check` compares rows per table and landing day,
  bronze against landing. Landing rows come from parquet footers in S3; bronze rows from
  Iceberg's `partitions` metadata table (per-file row counts summed by partition), so no data
  file is read. That is exact only while there are no delete files, which holds because bronze
  overwrites are copy-on-write; the tool checks it and fails a table that has any, rather than
  report counts that would be too high.
  The first version counted with a `groupBy` over the data and took over 10 minutes from the
  laptop (it read all 2,480 transaction files from S3); the metadata version takes about 75 s.
  Against the real tables it runs locally through `glue_session` (the Glue catalog and
  S3FileIO, the job's settings) with the read-only profile's exported credentials, which needs
  a second cached jar, `iceberg-aws-bundle` 1.11.0 (`fetch_jars.sh` fetches both). Tests
  check it against a local backfill, that it flags a day off by one row, and that it fails a
  missing table and a table with delete files.
- **Runs (Glue 6.0, G.1X):**

  | Run | Workers | Time | DPU-seconds |
  |---|---|---|---|
  | backfill (to 2026-11-01) | 4 | 523 s | 2,095 |
  | day 2026-11-02 | 2 | 120 s | 240 |
  | day 2026-11-03 | 2 | 94 s | 189 |
  | day 2026-11-03, rerun | 2 | 94 s | about 190 |
  | day 2026-11-03, rerun with the commit guard | 2 | 103 s | 206 |

  The backfill was slower on Glue than the same backfill on the laptop (116 s on local files):
  it reads ~9.4k small files from S3 and checks their footers first. Not investigated yet; the
  day runs are dominated by start-up.
- **Done-when, checked 2026-11-13:**
  - After the backfill, and again after each day, `bronze check` matched landing for all 8
    tables on every landing day (end state: `transactions` 1,636,005 rows over 2,482 landing
    days, the same total as the local scale 0.1 run in slice 1).
  - Rerunning `day 2026-11-03` committed a new snapshot (the table's metadata moved from
    version 5 to 6) and left every count unchanged.
  - The 8 tables are in the Glue catalog as Iceberg tables under `warehouse/lhs_bronze.db/`.
  - After the commit guard was deployed (ADR 0014, item 8), a further rerun of `day 2026-11-03`
    on Glue committed (metadata version 6 to 7) and `bronze check` still matched landing for
    all 8 tables, so serializable validation doesn't block a normal rerun.
- **Gotcha, again:** `terraform apply` recreated `lhs-simulator-writer`, so the CLI's cached
  session for the old role had to be deleted before the upload (as in the landing slice 4
  drill; the README describes it).

## As built: slice 4 (2026-11-13)

- **Maintenance job:** `lhs_bronze/maintenance.py` and a `maintenance` run mode in the entry
  point; `lhs-bronze-maintenance` (2 G.1X workers, 30-minute timeout) in `glue.tf`. Per table:
  `rewrite_data_files` (days older than 7, `min-input-files` 2), `rewrite_manifests`,
  `expire_snapshots` (keeps the newest), `remove_orphan_files` (at least a day). Each table's
  row count and data-column checksum (`check.fingerprint`) are taken before and after, and the
  run fails if they differ. No new IAM: the role already lists, reads, writes and deletes under
  `lhs_bronze.db/`. The procedures get the catalog-qualified table name; without the catalog,
  Iceberg first tries `lhs_bronze` as a catalog and logs a `CATALOG_NOT_FOUND` per call.
- **The checksum:** per row, `xxhash64` of the row as JSON (so moving a value to another
  column changes it), summed as `decimal(38,0)` (a 64-bit sum would overflow and, with ANSI
  mode on, fail). Order and file layout don't matter; duplicate rows count every time.
- **Local tests** (5): a day split into five files is compacted to one and old snapshots'
  files are deleted, checksum unchanged; recent days and snapshots are left alone; an orphan
  older than three days is removed and a younger one kept; the checksum ignores the run
  columns but sees a changed value; an orphan window under a day is refused.
- **The finding that corrected D6:** before writing the job, the real tables showed one data
  file per partition everywhere, so compaction can't reduce the file count (see D6).
- **Maintenance in AWS** (`--snapshot-days 0`, after slice 3's runs), 543 s, 1,087
  DPU-seconds. For every table: data files unchanged (compaction found nothing), files
  referenced by any snapshot down by 2 (the files the two reruns of 2026-11-03 replaced),
  manifests 4 to 1 (`merchants` already 1), snapshots 7 to 1, no orphans, checksum unchanged.
  Most of the time is probably the two checksum passes, each reading every data file (~9.4k
  small files); not measured. A cheaper option, if it matters: skip the checksum for a table
  whose compaction rewrote nothing.
- **Teardown drill**, from slice 4's state (all 8 checksums recorded from the maintenance run):

  | Step | Result |
  |---|---|
  | `destroy` | 37 resources in 29 s; afterwards no buckets, Glue database or jobs, log groups or `lhs-*` roles in the account |
  | `apply` | 37 resources in 63 s; `plan` empty afterwards |
  | upload | `sim_run.sh backfill --scale 0.1 --as-of 2026-11-01`, `day 2026-11-02`, `day 2026-11-03`: 399 s |
  | `lhs-bronze-backfill` | 547 s, 2,190 DPU-seconds |
  | `lhs-bronze-maintenance` (defaults) | 447 s, 895 DPU-seconds; nothing to do (all new), checksums taken |

  All 8 tables came back with the same row counts and data-column checksums as before
  (`transactions`: 1,636,005 rows), and `bronze check` matched landing on every landing day.
  The rebuild needed the cached `lhs-simulator-writer` CLI session deleted first, as before.
- **Maintenance runtime cut by 59% (after the drill, owner's request).** The job now times each
  step per table (Glue writes stdout to the log only when the job ends, so log timestamps
  couldn't show it). A baseline run with the slice 4 behaviour (`--verify full --parallel 1`)
  on the rebuilt tables: 483 s, 967 DPU-seconds; of its 433 s of maintenance, checksums took
  244 s (56%), orphan removal 118 s (27%), the before/after measurements 58 s (22 s of it
  Spark warming up on the first table), and compaction, manifests and expiry under 10 s
  together. Changes:
  - **Checksum only where data was rewritten** (`--verify changed`, the default). Only
    compaction rewrites data files, so only a table it rewrote is checksummed, comparing the
    snapshot before compaction (read with `VERSION AS OF`, before expiry can remove it) with
    the one after. Every table still gets two guards that read no data: the row count from the
    current data files' metadata must be unchanged, and no file orphan removal deleted may be
    one the table references (the known failure when listing and metadata spell paths with
    different schemes). `--verify full` keeps the old end-to-end checksum.
  - **Skip steps with nothing to do:** `rewrite_manifests` when a table has one manifest,
    `expire_snapshots` when no snapshot is old enough.
  - **Four tables at a time** (`--parallel`, default 4): each step is a few small Spark jobs.

  | Run | Job time | DPU-seconds | Maintenance |
  |---|---|---|---|
  | baseline (`--verify full --parallel 1`) | 483 s | 967 | 433 s |
  | default (`--verify changed --parallel 4`) | 197 s | 395 | 145 s |

  What's left is mostly Glue start-up (about 50 s) and orphan removal, which lists each table's
  prefix and compares it with every file the snapshots reference; with four tables at once each
  table's orphan step takes 30-57 s. Orphan files only come from failed or killed runs, so
  running that step less often than monthly would be the next cut, if needed.

## ADRs to write

- [0013](adr/0013-bronze-runs-as-glue-jobs-with-engine-neutral-pyspark.md): Bronze runs as
  Glue 6.0 jobs, with engine-neutral PySpark code (D1). Written.
- [0014](adr/0014-bronze-is-raw-partitioned-by-landing-day-and-replaced-per-day.md): Bronze is
  raw, partitioned by landing day and replaced per day (D3, D4). Written.

## Out of scope for this phase

- Silver, gold and dbt; Airflow (the jobs take a date, so a DAG can call them after the upload).
- Read access for Snowflake, Databricks and MotherDuck, and Lake Formation.
- Streaming ingestion (phase 2).
- Scale 1 and above; slice 3 runs at scale 0.1.

## Decisions for the owner

All decided on 2026-11-13:

- D1 (2026-11-13): Glue 6.0 jobs, with code that also runs under plain local PySpark 4.1.
- D2 (2026-11-13): Glue Data Catalog and a general-purpose lakehouse bucket, not S3 Tables.
- D3 (2026-11-13): landing columns and types unchanged; lineage columns `_landing_date`,
  `_source_file`, `_ingested_at`, `_run_id`; both merchant columns kept.
- D4 (2026-11-13): partition by `_landing_date`; daily runs overwrite `_landing_date = D` for
  every table; the backfill overwrites whole tables; silver tracks a landing-date watermark.
- D5 (2026-11-13): schema from `platforms.yml` (uploaded by Terraform, passed as a path);
  exact match per file and landing day, checked from footers; all columns optional; no schema
  evolution on write.
- D6 (2026-11-13): one bulk backfill; Iceberg format version 2; our own maintenance job after
  the backfill and monthly (7 days of snapshots, orphans older than 3 days, compaction of
  partitions older than 7 days); Glue's managed optimizers noted as the production alternative.
  Corrected in slice 4 (2026-11-13): compaction finds one file per partition, so the done-when
  measures deleted old files and manifests instead; retention days can be overridden per run.
- D7 (2026-11-13): one `lhs-bronze` role (no truth); a Terraform-owned log group with 14-day
  retention; code shipped as a Terraform-built zip, not a wheel.
