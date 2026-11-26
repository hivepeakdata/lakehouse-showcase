# Silver and gold design (dbt → Iceberg)

Status: complete; slices 1 to 6 built (see "As built"). All decisions made (owner,
2026-11-14; listed at the end).
Depends on: [bronze design](bronze-design.md) (complete), ADR 0008 (corruption at arrival),
ADR 0010 (truth readable only by tests), ADR 0012 (disposable infrastructure), ADRs 0013-0014
(bronze on Glue, raw, replaced per landing day)

## Purpose

Turn bronze's raw, append-everything tables into:

- **silver:** one clean row per row version and one current row per entity, with ADR 0008's
  corruption undone where the information exists to undo it, and counted where it doesn't;
- **gold:** a small set of business tables (facts, dimensions, marts) that the query engines
  (Snowflake, Databricks, MotherDuck) will read in a later phase.

Silver is where the pipeline proves its work: the simulator's truth is the answer key, and
silver is checked against it by a role the pipeline itself can't use (ADR 0010).

This phase adds the dbt project, the silver and gold Glue databases, the role dbt runs as and a
test-only role for truth. It does not build Airflow (only the command it will call), engine
access, Lake Formation or streaming.

## What exists today

- **Bronze**, 8 Iceberg tables in Glue database `lhs_bronze`
  (`s3://lhs-<acct>-lakehouse/warehouse/lhs_bronze.db/<table>/`), format version 2, partitioned
  by `_landing_date`, one data file per partition (ADR 0014, amendment). At scale 0.1 to
  2026-11-03: `transactions` 1,636,005 rows over 2,482 landing days.
- **Every bronze row** has the landing columns with landing types, `_op` (`insert`/`update`),
  `_extracted_at`, `_batch_id`, and the lineage columns `_landing_date`, `_source_file`,
  `_ingested_at`, `_run_id`. Every column is nullable. `transactions` has both `merchant_name`
  (files before 2024-07-01) and `merchant_descriptor` (from then on), each null where the file
  lacked it.
- **Row versions.** A row is emitted on its creation day (`insert`) and on every day a column
  changes (`update`, the full row). Six tables carry `updated_at` and change over time
  (`accounts`, `users`, `account_user_memberships`, `budgets`, `cards`, `transactions`);
  `merchants` and `business_entities` are insert-only and have no `updated_at`
  (`business_entities` has no timestamp at all). Within a key, each update's `updated_at` is
  later than the previous version's (simulator invariant 11). Nothing is ever hard-deleted:
  closing, cancelling and archiving are status updates.
- **What silver has to undo** (ADR 0008, rates from `platforms.yml`):

  | Corruption | Where | Rate | Recoverable? |
  |---|---|---|---|
  | Exact duplicates, half in the same batch, half 1-5 days later | every table | 0.2% of rows | Yes: exact copies |
  | Late rows, under the arrival day's `dt=` | every table | 1%, 1-5 days late | Yes: event time is in the row |
  | Updates before their inserts, children before parents | follows from late rows | | Yes for versions; orphans are temporary |
  | `merchant_id` set to null | `transactions` | 0.3% of rows | Often: other versions of the same transaction carry it |
  | `email` set to null | `users` | 0.1% | Often: other versions of the same user carry it |
  | Whitespace and case noise | `merchants.name` | 2% | Whitespace yes; `upper`/`lower` not from the row alone |
  | Raw statement descriptors instead of the merchant's name | `transactions.merchant_name` | 30% of rows before 2024-07-01, all after | Yes via `merchant_id` → `merchants.name` (truth's `merchant_name` is exactly that) |
  | `merchant_name` renamed `merchant_descriptor` | `transactions` files from 2024-07-01 | | Yes: coalesce |

- **Truth**: `s3://lhs-<acct>-truth/expense_product/<table>/dt=YYYY-MM-DD/`, the clean batches
  with the same metadata columns, always `merchant_name`, each version under its event day.
  Rows still held at the end of a run (late rows and cross-batch copies not yet released) are in
  truth but not yet in landing. No pipeline role can read it (ADR 0010).
- **Infrastructure:** `terraform/lakehouse` is currently destroyed (ADR 0012). Every AWS slice
  below starts with an `apply`, the simulator upload and the bronze backfill, each with the
  owner's OK.

## Proposed architecture

```
 lhs_bronze (Iceberg)          dbt (D1)                                     lhs_gold (Iceberg)
 8 raw tables       ──► staging (views)  ──► lhs_silver (Iceberg)       ──► dim_*, fct_transactions,
 by _landing_date       cast, trim,          <table>_versions: one row       mart_* (D8)
                        coalesce rename      per row version (D3, D4)
                                             <table>: current row per key
                                                       │
 lhs-<acct>-truth ──► lhs_truth (external tables) ─────┴──► reconciliation tests, test role only (D7)
```

- **Staging** (views in their own database, `lhs_staging`, D7): one per bronze table. Casts, trims, the merchant column
  coalesce, column renames to silver names. No dedupe, no joins.
- **Silver versions**, `<table>_versions`: one row per distinct row version, incremental by
  landing day. The history every other model is built from.
- **Silver current**, `<table>`: the latest version of each key, rebuilt or merged from the
  versions table, plus fills of immutable attributes from other versions (D4).
- **Gold**: built from silver current (and versions where history matters).
- **Reconciliation**: dbt tests (or pytest, D7) that compare silver with truth, run under a
  role that can read truth and can't write anything.

## Decisions

### D1. dbt engine and adapter

Checked on 2026-11-13 against the dbt docs (Athena configs, Glue setup, incremental strategies,
microbatch), the dbt-glue releases page and the AWS docs (Athena, Glue interactive sessions).

| Option | For | Against |
|---|---|---|
| **A. dbt-athena** (Athena engine v3, Trino SQL) | Serverless SQL: nothing to start, pay per data scanned ($5/TB, 10 MB minimum per query), so a daily run costs fractions of a cent. Iceberg tables in the Glue catalog are first-class: `table_type='iceberg'`, incremental `append`, `merge` (needs `unique_key`; engine v3 only) and `microbatch` (Iceberg only). Athena runs `OPTIMIZE ... REWRITE DATA USING BIN_PACK` and `VACUUM` for maintenance. The most common dbt pairing on AWS (who maintains the adapter today is checked in slice 2) | **Can't run locally:** every `dbt build`, including unit tests, needs AWS (CLAUDE.md's "no network" rule is for pytest, but it would no longer cover the SQL). **No `insert_overwrite` for Iceberg**, so no "replace this landing day" like bronze. **100 partitions per `CTAS`/`INSERT`** (`HIVE_TOO_MANY_OPEN_PARTITIONS`); `force_batch` works around it for table creation. Trino SQL, not Spark SQL: a second dialect beside bronze. Row-level changes (`MERGE`) are written as merge-on-read delete files (to confirm in slice 2), so compaction matters (D6) |
| B. dbt-glue (Glue interactive sessions, Spark SQL) | Same engine and dialect as bronze (Spark, Iceberg via `datalake_formats: iceberg`, catalog `glue_catalog`); `merge`, `insert_overwrite` and `append` for Iceberg | **Community-maintained** (aws-samples; dbt Labs lists it as "not supported"); the dbt setup page still says Glue 2.0/3.0, and no release note mentions Glue 5.x or 6.0 (latest release 1.12.4). Interactive sessions: 2 DPU minimum, 1-minute minimum billing per session, a minute or so of start-up per run. Can't run locally either. Needs `iam:PassRole` and session permissions on top of the data permissions |
| C. dbt-spark with `method: session`, run inside a Glue 6.0 job (and under local PySpark for tests) | One engine for bronze and silver; the **same adapter runs locally**, so dbt builds and unit tests run network-free against a local Iceberg catalog, exactly like bronze's tests (ADR 0013's pattern). `merge`, `insert_overwrite`, `append` for Iceberg; Spark `insert_overwrite` would allow "replace landing day D" | **Unusual:** dbt in-process inside a Glue job is not a documented pattern. dbt-core and dbt-spark installed with `--additional-python-modules` on every run, `target/` artifacts copied to S3 by hand, and logs mixed with Spark's. Glue job start-up (~50 s in bronze) on every run. Interactive development means a local Spark against S3 with exported credentials |
| D. dbt-duckdb writing Iceberg | Fast and local | Writing Iceberg into the Glue catalog from DuckDB is not mature enough to rely on; DuckDB is a query engine in this project (MotherDuck), not the writer |

**Decided (owner, 2026-11-14): A, dbt-athena.** C was the close second.

- It is the option with the least to run, the same argument that chose Glue jobs for bronze
  (ADR 0013): no sessions, no clusters, no packaging, and the cost is negligible.
- The two real costs are named and handled: the lost local loop (dbt runs against a dev
  database in AWS, D7, and dbt unit tests cover the SQL logic with fixtures, still in Athena);
  and the 100-partition limit, which D6's monthly partitioning fits under (83 months from
  2020-01 to 2026-11; the limit is reached in 2028-05, so D6 notes the escape).
- Two dialects (Spark for bronze, Trino for silver and gold) is normal in a lakehouse and a good
  interview point: Iceberg is what makes them share tables.
- **The development loop, weighed before deciding:** local Spark (C) would be quicker for
  working out the SQL logic against fixtures, offline and free, but pays Spark start-up
  (10-20 s) on every `dbt` command and is slow against the real tables, which it has to read
  over the network from S3. Athena adds a few seconds per query (parallelised by dbt's
  `threads`) and needs the stack applied, but runs next to the real data with nothing on the
  laptop.
- **Why not C:** dbt-spark is a dbt Labs adapter, but most dbt-on-Spark users are on
  dbt-databricks, and `method: session` inside a Glue job is not a documented production
  pattern; dbt-athena is the standard pairing. What C would have kept: one engine and dialect
  with bronze, network-free dbt tests, and Spark SQL that ports to dbt-databricks.
- B loses to both: the same Spark as C without local runs, on an adapter whose support for
  Glue 6.0 isn't documented.
- dbt Core, version pinned in slice 2 (dbt-athena tracks dbt-core minor versions). The dbt
  Fusion engine is not evaluated: its Athena support is unconfirmed.

### D2. Silver's shape: versions, current, or both

| Option | For | Against |
|---|---|---|
| **A. Two tables per source table: `<table>_versions` (every distinct row version) and `<table>` (current row per key)** | The versions table is the deduplicated history: one place where dedupe and late rows are handled, and point-in-time questions ("card status when the transaction was authorized") stay answerable. Current is a simple function of it. Reconciliation checks both against truth separately | Two tables per source; 16 silver tables |
| B. Current state only, merged from bronze | Half the tables; what most dashboards need | Dedupe, ordering and late-row logic all inside one merge; history gone, and with it the "versions equal truth's versions" test |
| C. dbt snapshots (SCD2) on top of current | dbt's built-in history | Snapshots record changes they see between runs of a current-state source; here the source is already a log of versions, so snapshots would rebuild worse history from it |

**Decided (owner, 2026-11-14): A, with validity columns from the start.** (The insert-only
tables' current tables were first decided as views; changed to tables the same day, below.)

- **Why A:** dedupe and late-row ordering happen once, when bronze rows become versions, and
  current state is then a plain "latest per key". Gold needs history: D8's "no transaction while
  the account was suspended" asks for the account's status at the transaction's time, which only
  versions have. Reconciliation gets two independent checks (versions against truth's versions,
  current against truth's latest), so a dedupe bug and a "latest per key" bug fail different
  tests. It is the change-data-capture pattern: keep the change log, derive state from it.
- **Why not C:** dbt snapshots build history by comparing a current-state source between runs.
  The backfill delivers six years of changes in one run, so a snapshot would see only each row's
  final state and lose every intermediate version (suspensions, freezes, credit increases).
- **Insert-only tables:** `merchants` and `business_entities` never change, so their current
  table holds the same rows as `<table>_versions`. It is still a stored table, rebuilt each run
  like the other current tables (D3), not a view: Athena views are stored in Athena's own
  dialect, which Snowflake, Databricks and DuckDB can't read, so a view would leave those
  engines without a current table to query (owner, 2026-11-14, after D3 rejected views for the
  same reason). The copy costs a few thousand rows. They get no validity columns
  (`business_entities` has no timestamp to start one from).
- **Validity columns** on the six changing tables' versions:
  - `valid_from` = the version's `updated_at`;
  - `valid_to` = the next version's `updated_at` for the same key (`lead(updated_at)`), null for
    the latest version;
  - `is_current` = `valid_to is null`.
  So the versions tables are SCD2 tables of the source rows, and point-in-time joins in gold are
  `valid_from <= t and (valid_to > t or valid_to is null)`.
- **Consequence for D3:** a new version changes the previous version's `valid_to`, and a late
  version arriving between two known versions changes its predecessor's. The incremental run
  therefore can't just insert new versions: for every key with a new version it recomputes
  validity over all of that key's versions and merges the changed rows back (updates as well as
  inserts). D3's design and slice 3's tests have to cover this.
- Cost: 16 stored silver tables, and roughly double `transactions`' storage (most
  transactions have an insert and a clearing or cancelling update): tens of MB at scale 0.1.

### D3. Incremental strategy: the `_landing_date` watermark, late rows and reruns

Bronze tells silver what to read by landing day, not by snapshot (ADR 0014, decision 7):
overwrite commits can't be read incrementally between snapshot ids.

| Option | For | Against |
|---|---|---|
| **A. `merge` on the version key, reading bronze where `_landing_date` > the target's max `_landing_date`** (optionally a lookback of N days), full refresh for the backfill | One query per model per run. **Late rows need no special handling:** the watermark is on arrival, so a late row is simply a row of the day it arrived; ordering comes from `updated_at` (D4). Rerunning day D reproduces the same rows (the simulator is deterministic), and a merge on the version key makes that a no-op | A rerun that *removes* rows (only possible after a spec or code change) can't delete what silver already merged: that case needs `--full-refresh`. A rerun of a day before the watermark needs a variable (`--vars '{from_date: D}'`) to lower the bound |
| B. `microbatch` with `event_time = _landing_date`, `batch_size = day` | dbt-native: each landing day is a batch, `dbt run --event-time-start D --event-time-end D+1` reruns exactly one day, `dbt retry` redoes failed batches. Batch = bronze's unit of replacement | On Athena each batch is a `merge`, so it has the same no-delete limit as A. **The backfill is ~2,500 daily batches**, each its own Athena query (a full refresh still batches from `begin`), roughly an hour or more even with `concurrent_batches`; a monthly batch size for the backfill means two configurations |
| C. Full rebuild of silver on every run | Simplest; always exactly a function of bronze; reruns and removals are free. At scale 0.1 bronze is ~265 MB, so a rebuild scans about that per model: cents | Not incremental, which is half of what this phase is meant to show; cost grows linearly with history (scale 1 is ~3 GB per pass) |

**Decided (owner, 2026-11-14): A**, with stored validity columns, the target's watermark as the
lower bound (lowered for a rerun by D9's bounds for `day D`), current tables rebuilt each run, and
`--full-refresh` as the backfill. Not microbatch.

- **The watermark lives in the target table:** `max(_landing_date)` of each versions table, so
  there is no state outside the data, and a failed run that committed nothing reruns from the
  same point. Each model's `merge` is one Iceberg commit.
- **No lookback window.** Event-time watermarks need one, because late data can land behind
  them. This watermark is on arrival: a row five days late belongs to the landing day it
  arrived on and is never missed. Lateness becomes an ordering problem, solved by `updated_at`,
  not a completeness problem. Bronze days are final once written (ADR 0011), so nothing behind
  the watermark changes unless a day is rerun.
- **Version key:** primary key plus `updated_at` for the six changing tables; primary key alone
  for `merchants` and `business_entities` (D4).
- **An incremental run on a changing table** (validity columns stored, D2):
  1. new versions: bronze rows (via staging) with `_landing_date` after the watermark,
     deduplicated on the version key, earliest `_landing_date` (then `_source_file`) first;
  2. touched keys: every id with a new version; its existing versions are read from the target
     and `valid_from`, `valid_to` and `is_current` are recomputed over old and new together
     (`lead(updated_at)` per id);
  3. `merge` on the version key: new versions are inserted; an existing version is updated only
     when its `valid_to` or a filled immutable attribute (D4) changed (dbt-athena's
     `update_condition`), so an idempotent rerun
     writes nothing, and a copy of an already-merged version leaves the first arrival's
     `_landing_date` and lineage alone.
  `merchants` and `business_entities` skip step 2: a `merge` on `id` that only inserts.
- **Late versions can't overwrite newer state.** An insert that lands after its update is
  merged with `valid_to` = the update's `updated_at`, and the update stays current. Until the
  late version lands, silver's history is short a version (D7's 5-day window allows for it).
- **Reruns:** the same content for day D (the normal case: the simulator is deterministic)
  finds the same version keys and no changed `valid_to`, so nothing is written. A rerun of a day
  before the watermark re-reads exactly that day: `dbt_run.sh day D` sets the bounds (D9). A rerun that removes rows (only
  after a spec or code change) can't be undone by a merge: the rule is `--full-refresh`, as for
  any change to a model's logic. A sparse table with nothing new (`merchants` landed on 6 days)
  keeps its old watermark and re-reads empty bronze partitions next time, at almost no cost; a
  stale watermark is harmless because the merge is idempotent.
- **Backfill = `--full-refresh`:** one `CREATE TABLE AS SELECT` per model over all of bronze,
  validity computed with the same window function; D6's monthly partitions keep it under
  Athena's 100-partition limit.
- **All eight current tables are rebuilt each run** as tables (`select ... where is_current`
  from the versions table; all rows for the insert-only two), so they can never drift from it, and current `transactions` can be
  partitioned by `month(transaction_date)` (D6). At scale 0.1 that reads about 100 MB per run,
  a fraction of a cent; revisit (incremental `merge` on `id`) at scale 1.
- **Alternatives rejected:**
  - *Validity computed in a view* over an append-only base table: much simpler SQL, but Athena
    views are stored in Athena's own dialect, which Snowflake, Databricks and DuckDB can't read;
    stored columns keep every silver table plain Iceberg.
  - *An explicit `run_date` from Airflow* as the only bound: matches bronze's interface, but
    every missed day needs its own catch-up run; the watermark catches up by itself, and
    D9's `day D` bounds still allow a targeted rerun.
  - *Current tables as views or incremental merges:* views have the same cross-engine problem
    and can't be partitioned; a merge is more to get wrong for no measurable saving at this
    scale.
  - *Microbatch:* ~2,500 daily Athena queries for the backfill, each a `merge` with the same
    no-delete limit, and the validity recompute would still be custom. It would have been the
    better fit on Spark (D1 C), where batches use `insert_overwrite`.

### D4. Deduplication and the corruption, rule by rule

| Problem | Silver rule | Alternative (rejected) |
|---|---|---|
| Exact duplicates within and across days | Keep one row per version key (D3); among copies, the earliest `_landing_date`, then `_source_file`, so the choice is deterministic and the lineage points to the first arrival | A hash of all data columns as the key: catches the same copies, but two genuinely different versions with the same `updated_at` would both survive and break uniqueness silently; the version key fails a `unique` test instead |
| Updates before inserts | Order versions by `updated_at`; `_op` is kept but never used for ordering. Tie on `updated_at` (should not happen, invariant 11): `update` after `insert`, then `_landing_date` | Trust `_op`: wrong exactly when the update lands first |
| Late rows | Nothing special (D3): arrival-based watermark, event-time ordering | |
| Children before parents (orphans) | Silver doesn't enforce foreign keys. `relationships` tests on silver are warnings that exclude children whose `_landing_date` is in the last 5 days (the maximum delay); gold joins with left joins and an "unknown" member | Drop or hold orphans until the parent lands: makes silver depend on processing order, which the versions design avoids |
| `merchant_name` / `merchant_descriptor` rename | Staging coalesces them into `merchant_descriptor_raw` (the string upstream sent) | Keep both columns in silver: bronze already answers "what did upstream send, when" |
| Descriptors instead of names | Silver `transactions.merchant_name` = `merchants.name` via `merchant_id` (truth defines it as exactly that); the raw string stays in `merchant_descriptor_raw` | Parse descriptors back to names: lossy (prefixes, truncation at 22 characters) and unnecessary while `merchant_id` is there |
| Null `merchant_id` (0.3%) | Fill from another version of the same transaction (most transactions have an `insert` and a clearing `update`, and nulls hit versions independently), in the versions table during D3's touched-key step; the rest stay null and are counted | Fuzzy-match the descriptor to a merchant name: guesswork; or drop the rows: loses spend |
| Null `users.email` (0.1%) | Same rule: email doesn't change, so take it from any version of the user | Leave null |
| `merchants.name` noise | Trim and collapse repeated spaces (undoes `leading_space`, `trailing_space`, `double_space`). Case can't be recovered from the row (`upper`/`lower` are 2 of the 5 variants, so ~0.8% of merchants): keep it as received, and reconcile names case-insensitively | Recover case from `transactions`: before 2024-07-01, 70% of transaction rows carry the clean name, so the most common mixed-case name per `merchant_id` is very likely the original. Clever and testable, but silver would then infer one table from another; kept as a stretch goal, not in the slices |

**Decided (owner, 2026-11-14): the rules in the table**, with these choices:

- **Orphans:** no foreign-key enforcement in silver; `relationships` tests warn, outside the
  5-day window; gold uses left joins and an "unknown" member.
- **Merchant name fixed in silver,** not only in gold, so reconciliation can check
  `transactions.merchant_name` against truth. Side effect, accepted: the ~0.8% of merchants
  whose case can't be recovered pass it on to their transactions' `merchant_name`.
- **Immutable attributes are filled in the versions table,** during D3's touched-key step (every
  version of a touched key is recomputed there anyway): a later version can fill an earlier
  one's null in the same merge, gold's point-in-time joins see filled values, and the versions
  reconciliation benefits. Alternative rejected: filling only in the current tables (one window
  function, but versions keep their nulls).
- **Ties on `updated_at`:** `update` after `insert`, then `_landing_date`, plus a `unique` test
  on the version key so a real tie fails loudly.

Two general rules follow, for ADR 0016:

- **Fill immutable attributes across versions, never mutable ones.** `merchant_id`, `email`,
  `created_at` and similar don't change in the spec, so any non-null version is the value; a
  status or limit is only ever taken from its own version.
- **Silver never drops a row silently.** A row without a primary key (none is expected: no
  primary key has null injection) would fail a `not_null` test rather than be filtered out.
  Residual unrecoverable values (nulls left after filling, wrong-case names) are counted by
  tests with thresholds from the spec's rates, so a change in the rate shows up as a failure.

### D5. Data quality: what fails the build

| Option | For | Against |
|---|---|---|
| **A. dbt tests with severities:** `unique` and `not_null` on silver keys and version keys (error); `accepted_values` on statuses and enums from `platforms.yml` (error); `relationships` (warn, with the 5-day orphan window); residual counts with `warn_if`/`error_if` thresholds | Uses dbt's own mechanism; a broken rule stops gold being built (`dbt build` runs tests between models) | Thresholds to choose |
| B. A quarantine table per model for rows failing rules | Common pattern; failed rows inspectable | No such rows are expected here (D4); a quarantine that is always empty is ceremony |
| C. dbt-expectations or similar packages | Richer tests | A dependency for what a few generic tests can do |

**Decided (owner, 2026-11-14): A.**

- **Accepted values come from the spec,** so the contract has one copy (as bronze reads its
  schemas from it, D5 there): a small script generates a YAML file of `accepted_values` tests
  from `platforms.yml`, the file is checked in, and a pytest check fails when it no longer
  matches the spec. dbt sees ordinary YAML, and a spec change shows up as a diff. Rejected: a
  Jinja macro reading the spec at compile time (no generated file, but reading files outside
  the dbt project is awkward and the tests are invisible in the YAML).
- **Thresholds for residuals come from the spec's rates** with a tolerance (null
  `merchant_id` after filling well under the 0.3% injection rate, for example), so changing a
  rate fails a test.
- **No quarantine tables** (B) and no test packages (C).

### D6. Partitioning, file layout and compaction

Bronze is partitioned for replaying landing days; silver and gold are partitioned for queries.

| Table | Partitioning | Why |
|---|---|---|
| `transactions_versions` | `month(updated_at)` | Each run's merge touches the last month or two (late rows are at most 5 days late); 83 partitions from 2020 |
| `transactions` (current), `fct_transactions` | `month(transaction_date)` | Queries filter by business date; rebuilt each run (D3), so the partitions are written whole |
| Other silver and gold tables | Unpartitioned | Small (thousands to tens of thousands of rows at scale 0.1); partitions would only add files |

Alternatives: **daily partitions** (match bronze, but ~2,500 partitions break Athena's 100 per
write on every full refresh, and each holds a few KB); **`_landing_date` partitions** in silver
(make the incremental read cheap but the table useless to filter by business date); **year**
(stays under 100 partitions for ever, but month is the grain the marts aggregate by). The
monthly limit is reached in 2028-05; the escape then is `force_batch` or year partitions for
the full refresh.

**Compaction now matters.** Unlike bronze (one file per partition, ADR 0014 amendment), every
incremental `merge` adds small files to the current month, and Athena writes row-level changes
as delete files. Options:

| Option | For | Against |
|---|---|---|
| **A. Generalise the bronze maintenance job** (`lhs-bronze-maintenance` becomes a lakehouse maintenance job taking a database list) and run it on `lhs_silver` and `lhs_gold` too | One maintenance tool with the guards already built (row count unchanged, no referenced file deleted, checksum on any table compaction rewrote, CLAUDE.md); Spark's `rewrite_data_files` handles delete files; here the "file count drops" check finally means something | The job's role then needs silver and gold prefixes; Spark maintaining tables Athena writes is two engines on one table (fine for Iceberg, but worth stating) |
| B. Athena `OPTIMIZE ... REWRITE DATA USING BIN_PACK` and `VACUUM` from a dbt macro (`dbt run-operation`) | Stays in dbt and in one engine; table properties `vacuum_min_snapshots_to_keep`, `vacuum_max_snapshot_age_seconds` set retention | A second maintenance implementation without the guards, unless rebuilt in SQL |
| C. `OPTIMIZE` as a post-hook on every incremental model | Never fragmented | Rewrites on every run; costs more than it saves at this size |
| D. Glue managed optimizers | AWS runs them | Same objection as in bronze D6: tables are created by dbt, not Terraform, and timing is AWS's |

**Decided (owner, 2026-11-14): the partitioning above, and option B: Athena maintains silver
and gold from a dbt macro.** Bronze keeps its own Spark job, `lhs-bronze-maintenance`,
unchanged.

- **The rule: each layer is maintained by the engine that writes it.** Spark writes bronze and
  maintains it; Athena writes silver and gold (through dbt) and maintains them. No table has two
  engines committing to it, Spark never has to compact the delete files Athena's merges leave,
  `lhs-bronze` keeps its bronze-only role, and dbt covers its own lifecycle (build, test,
  maintain).
- **What gets maintained:** compaction targets the versions tables, where every merge adds small
  files and delete files. Tables rebuilt each run (the current tables, gold) are rewritten whole,
  so they only need snapshot expiry and orphan removal; how dbt-athena swaps a rebuilt Iceberg
  table, and what it leaves behind, is checked in slice 2.
- **How:** `dbt run-operation maintain`, a macro that runs per table
  `OPTIMIZE ... REWRITE DATA USING BIN_PACK` (versions tables) and `VACUUM` (every table:
  snapshot expiry and orphan removal in one statement), with retention set through the table
  properties `vacuum_min_snapshots_to_keep` and `vacuum_max_snapshot_age_seconds` (7 days of
  snapshots, as bronze). Run after the backfill and then weekly, through D9's script.
- **The bronze guards, ported to SQL** (CLAUDE.md: maintenance must never change a table's
  data): every table's row count is unchanged; on a table that `OPTIMIZE` rewrote, a checksum
  over the data columns (a sum of Athena's `xxhash64` over each row) is unchanged. Any
  difference fails the run. The SQL version of bronze's "no referenced file deleted": after
  `VACUUM`, the checksum query runs on every table and reads every live data file, so a file the
  current snapshot still needs but `VACUUM` removed fails the run (a full scan per table, weekly:
  fractions of a cent at this scale).
- **Format:** Iceberg format version 2 on every table (as bronze, until every query engine reads
  v3); Athena creates only v2 tables, so nothing needs setting (slice 2); `write.target-file-size-bytes` left at the default.
- **What this costs:** two maintenance implementations (Spark for bronze, SQL for silver and
  gold), so the guard logic exists twice. Accepted: the alternative was two engines writing one
  table and widening a bronze role to the other layers.
- **Rejected:** A, generalising the bronze job (one tool, guards already built, but Spark
  maintaining Athena-written tables and a wider `lhs-bronze`); C, `OPTIMIZE` as a post-hook on
  every run (rewrites more than it saves at this size); D, Glue managed optimizers (tables
  created by dbt, not Terraform, and timing is AWS's, as in bronze D6). Athena maintaining
  bronze too was not considered worth it: the bronze job is built and measured, and compaction
  has nothing to do there.
- **Measured in slice 6:** data files of `transactions_versions` before and after; here the
  file count really does drop.

### D7. Glue databases, IAM and where truth is read

**Decided (owner, 2026-11-14): everything below as written, with the staging views in their
own database and reconciliation as dbt tests (A).**

**Databases** (Terraform-owned, tables created by dbt): `lhs_silver`, `lhs_gold`, `lhs_staging`
for the staging views, and `lhs_truth` for the truth tables (reconciliation). Development runs use the same databases
with a suffix (`lhs_silver_dev`, `lhs_gold_dev`) through a dbt target, so a half-finished model
never replaces a demo table. Alternative: one database per developer (`lhs_silver_<name>`):
unneeded with one owner.

**Staging lives in `lhs_staging`** (and `lhs_staging_dev`): staging models are Athena views,
which Snowflake, Databricks and DuckDB can't read, so they stay out of the databases those
engines will be given; they can still be queried while debugging. Rejected: ephemeral models
(dbt inlines them as CTEs, so no view exists at all, but staging can then be neither queried nor
tested on its own).

**Roles:**

- **`lhs-dbt`** (the pipeline role), assumed by the owner's Identity Center admin role through
  a CLI profile `lhs-dbt` (like `lhs-simulator`), and later by Airflow. It can:
  - Athena: run queries in its own workgroup `lhs-dbt` only (engine v3, result location
    enforced at `s3://lhs-<acct>-ops/athena/dbt/`, a per-query bytes-scanned limit as a cost
    guard);
  - Glue catalog: read `lhs_bronze`; get, create, update and delete tables and table versions
    in `lhs_silver`, `lhs_gold`, `lhs_staging` and their `_dev` twins (dbt-athena replaces Iceberg tables with
    a Glue rename swap, which needs delete);
  - S3: read `warehouse/lhs_bronze.db/`; read, write and delete under `warehouse/lhs_silver*.db/`
    and `warehouse/lhs_gold*.db/`; read and write its Athena results prefix;
  - nothing on truth, and no write on bronze.
- **`lhs-reconcile`** (test-only): read `lhs_truth` and the truth bucket, read silver and gold,
  run queries in its own workgroup `lhs-reconcile`. No write to any table.

**Truth in the catalog:** Terraform creates one external (Hive-style parquet) table per truth
table in `lhs_truth`, with partition projection on `dt` so no crawler or `MSCK REPAIR` is
needed. Truth's schema comes from `platforms.yml` like bronze's.

**How reconciliation reads truth:**

| Option | For | Against |
|---|---|---|
| **A. dbt tests tagged `truth`, run with a separate target whose profile uses `lhs-reconcile`** (`dbt test --select tag:truth --target reconcile`) | Same tool as every other test; IAM enforces ADR 0010: a model that `ref`s truth fails under `lhs-dbt`, so silver can't be built from the answer by accident | Two targets to keep straight; truth sources must be excluded from the pipeline's `dbt build` |
| B. pytest that reads truth parquet (pyarrow) and silver (via Athena or pyiceberg), under `lhs-reconcile` | Outside dbt entirely, like the simulator's invariant tests | A second test runner and SQL-free comparison code |
| C. Local only: compare local truth with silver exported to the laptop | No truth role at all | Breaks ADR 0010 decision 4 (reconciliation from CI or Airflow) |

**Decided: A**, with the truth sources declared in their own dbt package directory so the
pipeline's selectors never reach them.

**What reconciliation asserts** (all on data columns; `_extracted_at` and `_batch_id` differ by
design for late rows):

1. **Versions, no extras:** every silver version is a truth version (after D4's cleaning).
2. **Versions, none missing:** every truth version whose event day is at least 5 days before the
   last landing day is in silver. Versions from the last 5 days may still be held (ADR 0008), so
   they are allowed to be missing; this avoids reading the simulator's saved held-row queue.
3. **Current state:** silver's current row per key equals truth's latest version per key, under
   the same 5-day rule.
4. **Expected residuals:** the rows that differ do so only in the unrecoverable classes of D4
   (null `merchant_id` or `email` with no other version, `merchants.name` case), and their
   counts are within tolerance of the spec's rates.

### D8. Gold: which marts, and how they are built

**Decided (owner, 2026-11-14): this first set, type 1 dimensions, tables rebuilt each run, a
Kimball star.** Small, each answering a question the product has:

- **Dimensions** (type 1, current): `dim_account` (with its business entity), `dim_user`,
  `dim_card`, `dim_budget`, `dim_merchant`; a bridge `bridge_account_user` for memberships.
- **`fct_transactions`:** one row per transaction, current status, keys to every dimension,
  refunds linked to their purchase, `merchant_name` from `dim_merchant`.
- **`mart_budget_period_spend`:** approved spend per budget and calendar period against the
  budget amount (the simulator's limit rules, ADR 0005).
- **`mart_account_monthly_spend`:** spend per account and month against its credit limit, by
  merchant category.

The simulator's rules become **business tests on gold**: approved period spend never exceeds the
budget amount or a card's spend limit; every canceled purchase broke a limit; no transaction is
authorized while its account is suspended or after it closed. A pass means the whole chain,
landing to gold, kept the meaning of the data, not just its rows. The point-in-time tests join
`fct_transactions` to the silver versions tables on their validity columns (D2), for example
`accounts_versions` for "suspended at `authorized_at`", so the dimensions can stay type 1 and
history is still tested. A type 2 `dim_card` would be little more than `cards_versions` renamed,
cheap to add when a mart needs it.

| Choice | Decided | Alternative (for later or rejected) |
|---|---|---|
| Dimension history | Type 1 (current) first | Type 2 for `dim_card` and `dim_account` from silver versions (status history), added when a mart needs it |
| Materialization | `table`, rebuilt each run (at scale 0.1 `fct_transactions` scans ~100 MB: a fraction of a cent) | Incremental `merge` for `fct_transactions`, when a measured run time or scan size asks for it |
| Modelling style | Kimball star (facts and conformed dimensions) | One wide table per question (OBT): simpler for BI, but repeats dimensions in every mart |

### D9. How Airflow will call dbt (interface only)

The interface is fixed now; Airflow itself is its own phase. As with `sim_run.sh` (ADR 0011),
the command is built and tested first, and Airflow then only calls it. The daily chain Airflow
will run, serially (`max_active_runs=1`, as bronze), each step only after the previous one
succeeded:

```
sim_run.sh day D  →  lhs-bronze-day (D)  →  dbt_run.sh day D  →  dbt_run.sh reconcile
                                                              weekly: dbt_run.sh maintain
```

**Decided (owner, 2026-11-14): a script, `scripts/dbt_run.sh`** (bash, `set -euo pipefail`,
shellcheck, dbt run through `uv run --project dbt`), with four subcommands:

| Command | Runs | Role |
|---|---|---|
| `day D` | `dbt build` of the pipeline models and their tests (truth tests excluded) for landing day D | `lhs-dbt` |
| `backfill` | `dbt build --full-refresh` | `lhs-dbt` |
| `reconcile` | `dbt test --select tag:truth --target reconcile --no-populate-cache` (slice 4); since ADR 0024, `dbt build`: each truth table is copied once, then the tests read the copies | `lhs-reconcile` |
| `maintain` | `dbt run-operation maintain` (D6) | `lhs-dbt` |

- **Bounds for `day D`:** each model reads landing days from **min(W+1, D) to D**, where W is
  its own watermark (D3). The script passes D as `to_date`; the models compute the lower bound.
  A normal day (W = D−1) reads D; a catch-up after missed days (W < D−1) reads every missed day,
  so the watermark can never jump past one; a rerun (W ≥ D, for example after Airflow clears
  the task) re-reads exactly D, which the idempotent merge makes safe. The upper bound means
  `day D` never picks up D+1 even if bronze has processed it, so a run for a date always means
  the same thing, which Airflow's backfill and catch-up rely on. Rejected: no upper bound (each
  run reads everything new; simpler, but "which run processed day X" stops having one answer).
- **Failure:** each model commits on its own, so a failed run can leave some versions tables
  advanced and others not; every model has its own watermark, so the rerun resumes each where
  it stopped. Gold is rebuilt every run, so the first successful rerun makes it consistent
  again; between the two, gold lags silver and the failed task is visible.
- **Reconciliation is its own command and its own Airflow task,** under `lhs-reconcile`, so the
  pipeline step never holds credentials that can read truth: ADR 0010 carried into
  orchestration. A failed reconciliation doesn't undo the day's silver; it says silver diverged
  from the answer key.
- **Artifacts:** after every run, `run_results.json` and `manifest.json` go to
  `s3://lhs-<acct>-ops/dbt/<date>/<run id>/`; any failed model or test exits non-zero.
- **Credentials come from the caller:** the script assumes no role. Locally,
  `AWS_PROFILE=lhs-dbt` (or `lhs-reconcile`); in Airflow, the task's role. `profiles.yml` has
  three targets: `prod`, `dev` (the `_dev` databases, D7) and `reconcile` (slice 4 added
  `reconcile_dev`, which checks the `_dev` databases). The script is the same
  everywhere, and the choice of role stays in infrastructure, where IAM reviews it.
- **Deferred to the Airflow phase:** how Airflow runs the script (a `BashOperator`, a container on
  ECS, or astronomer-cosmos with one task per model). dbt's Python dependencies often clash with
  Airflow's own (a known MWAA pain point), which is a reason to keep dbt in its own uv
  environment behind a script, and points to a container. Cosmos would give per-model retries
  and visibility, but commits to an Airflow design, so it is that phase's choice.

## Terraform

All in `terraform/lakehouse` (disposable, ADR 0012), each change with the owner's OK:

- `aws_glue_catalog_database`: `lhs_silver`, `lhs_gold`, `lhs_staging`, their `_dev` twins, and
  `lhs_truth`, with locations under `warehouse/` (truth's points at the truth bucket).
- `aws_glue_catalog_table` for each truth table (external parquet, partition projection on
  `dt`), columns from `platforms.yml` via `yamldecode`.
- Athena workgroups `lhs-dbt` and `lhs-reconcile` (engine v3, enforced result locations under
  `ops/athena/`, bytes-scanned cutoff, `force_destroy`), and an S3 lifecycle rule expiring
  Athena results after 7 days (the ops bucket's first lifecycle rule).
- Roles `lhs-dbt` and `lhs-reconcile` with `aws_iam_policy_document` policies naming their
  buckets, prefixes, databases and workgroups (no `*` on data actions); trust for the account's
  Identity Center roles, as `lhs-simulator-writer` has.
- dbt creates every silver and gold table; Terraform never manages them (as for bronze).
  `destroy` drops them with the databases. A rebuild is `apply`, upload, bronze backfill,
  `dbt_run.sh backfill`.

## Cost

- **Athena (D1 A):** $5 per TB scanned, 10 MB minimum per query. A daily run of ~30 models is
  ~30 queries, most at the minimum: well under a cent. A full refresh at scale 0.1 reads bronze
  (~265 MB) a few times: about a cent. Tests add a query each, also at the minimum.
- **Storage:** silver and gold at scale 0.1 are smaller than bronze (deduplicated, compressed):
  pennies a month while the stack is up.
- **Glue (D1 B or C, for comparison):** interactive sessions bill per DPU-second with 2 DPUs and
  one minute minimum; a Glue job run like bronze's day job is ~200 DPU-seconds. Either is cents
  per day.
- The `lhs-monthly-cost` budget ($25) stays the backstop; the workgroups' bytes-scanned cutoff
  stops a runaway query.

## Build slices

Every AWS slice starts from a destroyed stack: `apply` (with the owner's OK), the scale 0.1
upload and the bronze backfill.

| Slice | Scope | Done when |
|---|---|---|
| 1 | Terraform: silver, gold, staging, dev and truth databases; truth external tables; Athena workgroups; `lhs-dbt` and `lhs-reconcile` roles; CLI profiles in the README | `plan` empty after apply; IAM simulation: `lhs-dbt` can read bronze, write under silver and gold, and can't read truth or write bronze; `lhs-reconcile` can read truth and silver and write nothing but its Athena results; an Athena query on `lhs_truth.transactions` under `lhs-reconcile` returns truth's row count, and the same query under `lhs-dbt` is denied |
| 2 | `dbt/` project (uv, dbt-core and the D1 adapter pinned), bronze sources, staging views, and `transactions_versions` and `merchants_versions` (the hardest cases) | Version keys unique; no exact duplicates left; row count equals bronze's count of distinct version keys; a second run with no new landing day changes nothing (same row count and a data-column checksum, as in bronze); rerunning bronze `day D` then dbt leaves silver unchanged; a full refresh equals the incremental chain (backfill to D−2, then D−1, then D); the merge's write mode (delete files or rewritten files) recorded |
| 3 | The other six versions tables and all eight current tables; accepted values generated from the spec (D5); dbt unit tests for each D4 rule | Unit tests with fixtures: an update landing before its insert, an old version landing after a newer one, a duplicate across days, a null `merchant_id` filled from the other version, `merchants.name` whitespace variants; current tables have one row per key; `not_null` and `unique` pass on every key; per key, validity ranges don't overlap or leave gaps and exactly one version has `is_current`; a late version arriving between two known versions updates its predecessor's `valid_to`; a later version fills an earlier one's null `merchant_id`; the generated accepted-values YAML matches `platforms.yml` (pytest) |
| 4 | Reconciliation: truth sources, `tag:truth` tests run under `lhs-reconcile` | D7's four assertions pass at scale 0.1; residual counts are within tolerance of the spec's rates; a deliberately broken model (dedupe removed) makes them fail; under the `lhs-dbt` target the truth tests can't run (access denied) |
| 5 | Gold: dimensions, `fct_transactions`, the two marts, the business-rule tests | Every business test passes; `fct_transactions` row count equals silver current `transactions`; every fact row has a dimension key (unknown members counted, zero outside the orphan window) |
| 6 | Maintenance for silver and gold (D6), `scripts/dbt_run.sh` (D9), daily runs in AWS, teardown drill | After the simulator, bronze and `dbt_run.sh day` for two days, `dbt_run.sh reconcile` passes; skipping a day and running the next reads both (catch-up); rerunning an earlier day changes no row; artifacts are in `ops/dbt/`; shellcheck passes; maintenance lowers the data-file count of `transactions_versions` and leaves row counts and checksums unchanged; `destroy`, `apply`, upload, bronze backfill and `dbt_run.sh backfill` give the same silver and gold checksums as before |

## As built: slice 1 (2026-11-14)

Terraform in `terraform/lakehouse` (`silver_gold.tf`, `iam.tf`, `s3.tf`), applied with the owner's
OK from a destroyed stack: 58 resources added (the whole root), then a scale 0.1 simulator upload
to 2026-11-01.

- **Databases:** `lhs_staging`, `lhs_silver`, `lhs_gold`, their `_dev` twins (locations
  `warehouse/<db>.db`), and `lhs_truth` (location the truth bucket's `expense_product/`).
- **Truth tables:** one external parquet table per spec table, columns from `platforms.yml`
  through `yamldecode` (spec types mapped to Hive types the way the simulator writes them: `uuid`
  as `string`, `integer` as `bigint`, `timestamp_utc` as `timestamp`; an unknown type fails the
  plan), then the metadata columns. `dt` is a **string** partition key with a `date` projection
  (`yyyy-MM-dd`, range from the spec's `start_date` to `NOW`), the pattern AWS documents: the
  projection type only says how to build paths, so queries filter with strings
  (`dt >= '2026-11-01'`), not DATE literals.
- **Workgroups** `lhs-dbt` and `lhs-reconcile`: engine v3, configuration enforced, results under
  `ops/athena/<name>/` with SSE-S3, a 1 GiB bytes-scanned cutoff per query (about four times all
  of bronze at scale 0.1), `force_destroy`. Results expire after 7 days (the ops bucket's first
  expiry rule).
- **Roles** (as D7, with what the docs and the build added):
  - both are trusted by the Identity Center admin role through one trust document, now shared
    with `lhs-simulator-writer`;
  - `lhs-dbt` gets create, update and delete on tables and Glue table versions in its six
    databases (dbt-athena's swap and `versions_to_keep`), and S3 read, write and delete under
    `warehouse/lhs_silver*` and `warehouse/lhs_gold*`, not `lhs_silver*.db/`: the pattern covers
    both `<db>.db/` and dbt-athena's `<schema>/` naming, which slice 2 settles. Staging gets no
    S3 prefix (views). No `CreateDatabase`, no Glue partition writes, no `ops/dbt/` (slice 6);
    slice 2 adds whatever dbt-athena turns out to need;
  - `lhs-reconcile` reads silver and gold in prod and `_dev`, so truth tests can run against dev
    while slice 4 is written;
  - `s3:ListBucketMultipartUploads` (Athena lists in-progress uploads in every bucket it writes
    to) is a statement of its own without the `s3:prefix` condition: on the lakehouse and ops
    buckets for `lhs-dbt`, on ops for `lhs-reconcile`.
- **Checked against AWS docs** (aws-mcp): Athena `MERGE` always writes merge-on-read positional
  deletes, whatever the table properties say, so D6's compaction of the versions tables is
  needed (D1's "to confirm in slice 2" is answered). Neither AWS nor dbt documents the Glue
  permissions dbt-athena needs; the grants above come from the adapter's code, and slice 2 is
  their real test.
- **Done-when, checked 2026-11-14:**
  - `terraform plan` after the apply: no changes;
  - IAM simulation (`simulate-principal-policy`, 39 cases, all as expected): `lhs-dbt` can read
    bronze objects and catalog, write and delete under silver and gold (prod and dev), write its
    own Athena results and query only in `lhs-dbt`; it can't read truth (objects, listing,
    catalog), write or delete bronze, update a bronze table, delete a database, read
    `lhs-reconcile`'s results or the simulator's state, or use another workgroup.
    `lhs-reconcile` can read truth and silver/gold objects and catalog, write its own results and
    query only in `lhs-reconcile`; it can't read bronze, write or delete any table data, create,
    update or delete any table, or write anywhere else in ops. The simulation needs
    `aws:RequestedRegion=us-west-2` as context: without it the org's region SCP denies every
    action (`AllowedByOrganizations: false`), allows included;
  - `select count(*) from lhs_truth.transactions` under `lhs-reconcile`: 1,628,992, equal to the
    local truth files (1,336 for `dt = '2026-11-01'`, days 2020-01-18 to 2026-11-01). The same
    query under `lhs-dbt` fails: not authorized to perform `glue:GetDatabase` on `lhs_truth`, so
    it is stopped at the catalog before any S3 read;
  - also: all 8 truth tables' counts equal local truth, and `sum(amount)` (211,904,602.93),
    `max(updated_at)` and the null count of `merchant_name` (0) match the local files.
- **Found for slice 4:** Athena reads truth's microsecond timestamps at millisecond precision
  (`23:59:01.956815` comes back as `23:59:01.956`) in these Hive tables. Reconciliation has to
  compare timestamps at milliseconds, or truncate silver's to match.

## As built: slice 2 (2026-11-14)

Against the stack from slice 1 (applied, scale 0.1 landing to 2026-11-01): the
`lhs-bronze-backfill` job (530 s; `bronze check` matched landing for all 8 tables), then
`dbt/` against the `dev` target (`lhs_staging_dev`, `lhs_silver_dev`).

- **Project:** `dbt/`, a uv project (not a package) pinning **dbt-core 1.11.9 and dbt-athena
  1.11.1**. dbt-athena is now maintained by dbt Labs in `dbt-labs/dbt-adapters`
  (`dbt-athena-community` is a shim that installs it), which answers D1's open question. Not
  dbt-core 1.12: it depends on `dbt-core-experimental-parser`, whose build downloads a binary
  from GitHub, and dbt-athena is on the 1.11 line anyway. `profiles.yml` is in the project
  (targets `dev`, `prod`, `reconcile`; bucket names from `LHS_ACCOUNT_ID`, credentials from
  `AWS_PROFILE`, D9). A `generate_schema_name` override gives Terraform's fixed database names:
  `lhs_staging`/`lhs_silver` in prod, with `_dev` for every other target (the `reconcile`
  target's databases are settled in slice 4). dbt tests are in `data_tests/`; `tests/` is
  pytest, which needs no AWS (staging selects every spec column, every spec table is a source).
- **Staging:** 8 views, one per bronze table: the merchant column coalesce
  (`merchant_descriptor_raw`), `merchants.name` trimmed with runs of spaces collapsed, lineage
  columns kept. No casts after all, because of timestamps (next point).
- **Timestamps (found in this slice):** bronze's are `timestamp(6) with time zone` in Athena.
  Athena creates Iceberg `timestamp` columns only (no time zone) and refuses `timestamp(3)`, and
  an Athena view's columns are stored as Hive types, which have no `timestamp(6)` (creating the
  view fails; a plain `timestamp` would cut microseconds). So staging passes bronze's timestamps
  through unchanged and **silver converts them when it reads staging**, to UTC
  `timestamp(6)`, chosen by column type (`utc_select` macro), not a hand-kept list
  ([ADR 0019](adr/0019-silver-timestamps-are-zone-less-utc-at-microseconds.md)). Silver keeps
  bronze's microseconds; reconciliation still compares at milliseconds (slice 1 finding).
- **`merchants_versions`:** `merge` on `id` with `update_condition='false'`, so it only inserts;
  among copies, the earliest `_landing_date`, then `_source_file`.
- **`transactions_versions`:** as D3: new versions deduplicated on `(id, updated_at)` (first
  arrival wins); touched ids' existing versions read back and recomputed together with the new
  ones (`valid_to` = `lead(updated_at)`, `merchant_id` filled from any version of the
  transaction, `merchant_name` from `merchants_versions`); the merge updates only
  `merchant_id`, `merchant_name`, `valid_to`, `is_current`, and only when one changed, so
  lineage stays the first arrival's. Partitioned by `month(updated_at)`. Two additions:
  - **Touched ids also include versions with a `merchant_id` but no `merchant_name`,** so a
    transaction whose merchant lands later than it (a late merchant row) gets its name on the
    run that brings the merchant, not never.
  - **Ties on `updated_at`:** after deduplicating on the version key there can be none, so D4's
    tie order isn't needed in the window. Instead a generic test, `copies_identical`, checks that
    the rows sharing a version key in staging agree on every data column (ADR 0008 makes copies
    exact). A real tie (two different rows, one key) fails it instead of being collapsed
    silently, which was D4's reason for the version key.
- **Bounds (D9):** `landing_bounds()` reads the model's watermark with a query at compile time
  and writes the bounds as date literals, so Athena prunes bronze's `_landing_date` partitions
  (a subquery bound would leave that to dynamic filtering). `--vars '{to_date: D}'` sets D;
  without it there is no upper bound (dev runs). A full refresh with `to_date` stops at D,
  which the chain test below uses.
- **How dbt-athena does it (D6's open question):** a `merge` model first creates
  `<table>__dbt_tmp` as an **Iceberg table in the same database** (same partitioning), runs one
  `MERGE INTO ... USING` it, then drops it with its files. A full refresh of an existing Iceberg
  model builds `<table>__dbt_tmp` at a new unique location, renames the live table to
  `__bkp`, renames the new one into place and drops the backup with its files: with
  `s3_data_naming: schema_table_unique` the tables live at
  `warehouse/<database>/<table>/<uuid>/` (not `<database>.db/`), and after the refreshes below
  only the live table's folder remains. Slice 1's grants were enough: no IAM change.
- **Merge write mode, measured:** merge-on-read. The 2026-10-31 run merged 2,823 rows into
  `transactions_versions` as 1 new data file plus 1 delete file of 1,215 position deletes
  (the earlier versions whose `valid_to` it closed); 2026-11-01: 2,283 rows, 2 data files, 2
  delete files (937 position deletes). D6's compaction of the versions tables is needed.
- **Done-when, checked 2026-11-14:**
  - Tests pass: `unique` and `not_null` on `merchants_versions.id`;
    `unique_combination(id, updated_at)` and `not_null` on `transactions_versions`;
    `copies_identical` on both staging models (so no different rows were merged as copies).
  - No exact duplicates left, and row counts equal bronze's distinct version keys:
    `transactions_versions` 1,628,944 (bronze 1,632,157 rows), `merchants_versions` 5,000
    (bronze 5,006); 814,988 current transaction versions, one per distinct id.
  - A second run with no new landing day: both models merged 0 rows, row counts and checksums
    (`dbt run-operation fingerprint`, every column) unchanged, and no new Iceberg snapshot.
  - Bronze `day 2026-11-01` rerun on Glue (100 s, new `_run_id` on that day's rows), then
    `dbt run --vars '{to_date: "2026-11-01"}'` (a rerun below the watermark): 0 rows merged,
    checksums unchanged, so the first arrival's lineage was kept.
  - A full refresh equals the incremental chain: `--full-refresh` to 2026-10-30, then
    2026-10-31, then 2026-11-01 gives the same row count and checksum as one full refresh
    (`transactions_versions` 1,628,944, checksum 4310910373080998372248).
  - Residuals: 4,931 bronze transaction rows have a null `merchant_id`; after filling, 13 silver
    versions do (and so lack `merchant_name`). Slice 3's residual test gets its threshold
    from the spec.
- **Timing:** a full build of the 2 staging views, 2 versions models and 8 tests takes about 45 s;
  an incremental day about 35 s for the two models.

## As built: slice 3 (2026-11-14)

Against the same stack (scale 0.1 landing and bronze to 2026-11-01), `dev` target.

- **One versions implementation** (`macros/versions.sql`): `version_ctes` (D3's three steps:
  new versions deduplicated first-arrival, touched ids read back, immutable `fill` columns and
  `valid_to` recomputed) and `changing_versions` on top for the five plain changing tables;
  `transactions_versions` uses `version_ctes` plus its merchant-name join and extra touched ids;
  `insert_only_versions` for `merchants` and `business_entities`. Column lists come from the
  staging view (which pytest ties to the spec), so no model hand-copies them. Slice 2's two
  models were moved onto the macros; a full refresh to 2026-11-01 gave the same checksums as
  slice 2 (`transactions_versions` 4310910373080998372248, `merchants_versions`
  -230524628340260439790), so the refactor changed nothing.
- **Filled columns:** `transactions.merchant_id` and `users.email`, the spec's null-injection
  columns (D4: immutable, filled across versions). No other column has injected nulls.
- **Current tables:** `current_from()` selects `is_current` rows (every row for the insert-only
  two) with every column but `valid_to` and `is_current`; `valid_from` stays (when the state
  began). `transactions` is partitioned by `month(transaction_date)` (D6).
- **Generated properties (D5), wider than D5 said:** dbt accepts one properties entry per model,
  so generated accepted values can't sit beside hand-written tests of the same model.
  `scripts/gen_silver_yml.py` therefore generates all of `models/silver/_silver.yml` from
  `platforms.yml`: version keys (`unique_combination(id, updated_at)` or `unique` on `id`),
  `not_null` on keys, `valid_history`, accepted values (categorical columns and `_op`),
  and per null-injected column `filled_across_versions` plus `null_share_at_most` the spec's
  rate. pytest regenerates it and fails on any difference. Accepted values sit on the versions
  tables only (current rows are a subset).
- **Spec change:** two columns emit values their distribution doesn't list: `transactions.status`
  (`pending` before clearing) and `merchants.country` (the catch-all `other` is drawn from a
  pool in the simulator's code). Both now carry `values:` (the field `_op` already had); the
  simulator checks that `values` covers the distribution (`other` is exempt only where `values`
  lists a pool beyond the distribution, since `merchants.category` has a real `other`), and a
  test pins the country list to `pools.OTHER_COUNTRIES`. `terraform plan` now shows the bronze job's spec copy
  (`aws_s3_object.bronze_spec`) to update: harmless (bronze reads types only), synced by the
  next apply.
- **New generic tests:** `valid_history` (each `valid_to` is the next `valid_from`, the last is
  null, only it is current: no gaps, overlaps or second current row); `filled_across_versions`
  (no key mixes a value and a null, or two different values, in an immutable column: the fill
  takes any version's value, so this checks the column really never changes; exact, so the
  share threshold can stay at the spec's rate); `null_share_at_most`. `copies_identical` now covers all 8 staging
  models.
- **dbt unit tests** (`models/silver/_unit_tests.yml`, run by `dbt build`): an update landing
  before its insert plus a copy of it two days later, with the insert's null `merchant_id`
  filled from the update (full build); a version landing between two known ones, moving its
  predecessor's `valid_to`, and a later version filling an earlier one's null `merchant_id`
  (incremental, `this` fixture); `email` filled while `is_active` stays per version; the
  `merchants.name` whitespace variants, with upper case kept. A deliberately wrong expectation
  fails. Three adaptations were needed on Athena:
  - in a unit test `ref()` renders as a fixture CTE the catalog can't describe, `this` is a
    string, and `graph` is empty, so column introspection resolves the fixture to its built
    relation by the project's layout (`built_relation`), and `landing_bounds()` reads every
    fixture row;
  - dbt's `unit` materialization learns the output's types from an empty temp table, which
    dbt-athena makes a Hive table, and Hive has no `timestamp(6)`. `macros/unit_test_materialization.sql`
    is dbt-core 1.11.9's materialization with that one step changed: an Iceberg table, always in
    the silver database (so a staging model's unit test needs no S3 grant on staging, D7), named
    per unit test so tests of one model run in parallel, dropped after (Athena's `DROP TABLE`
    removes an Iceberg table's files). It has to be re-copied when dbt-core is upgraded;
  - unit tests need the upstream models built (the column types come from them), so they run
    after a first build, as `dbt build`'s order gives.
- **Done-when, checked 2026-11-14:**
  - `dbt build --vars '{to_date: "2026-11-01"}'`: 105 nodes pass (24 models, 77 data tests,
    4 unit tests), so current tables have one row per key, `not_null` and `unique` hold on every
    key, every validity history is gap-free with one current version, and accepted values hold;
  - versions counts equal bronze's distinct version keys: `accounts` 1,757, `users` 2,513,
    `account_user_memberships` 2,315, `budgets` 2,981, `cards` 4,702, `business_entities`
    1,005 (plus slice 2's two);
  - a full refresh equals the incremental chain (full refresh to 2026-10-30, then 10-31, then
    11-01) on all 16 tables (row counts and checksums); a second run with no new landing day
    merges 0 rows into every versions table and leaves all 16 checksums unchanged;
  - residuals: 1 null `email` in bronze, 0 after filling; 13 `transactions_versions` rows (9
    current transactions) keep a null `merchant_id`; 1,017 current transactions are `pending`;
  - pytest: the generated `_silver.yml` matches the spec.
- **Timing:** a full build with all tests about 3.5 minutes; the data tests are ~3 s each,
  4 at a time.
- **Not in this slice:** `relationships` tests with the 5-day orphan window (D4, D5) are not
  built yet; they fit the generator (`references` in the spec) and belong with gold's unknown
  members in slice 5.

## As built: slice 4 (2026-11-14)

Against the same stack (scale 0.1 landing, bronze and `dev` silver to 2026-11-01), the
`reconcile_dev` target under `lhs-reconcile`.

- **Two generic tests, attached to the truth sources** (`models/truth/_truth.yml`, generated by
  `scripts/gen_silver_yml.py` from `platforms.yml` with the silver file, and pinned by pytest):
  - `matches_truth` (assertions 1-4 per table): full outer join of a silver table and its truth
    table on truth's data columns (not `_*`, not `dt`), returning `extra` (silver key not in
    truth), `missing` (truth row from at least 5 days before the last landing day not in
    silver), `differs` (a column differs other than by an allowed residual class; `differing`
    names the columns) and `duplicate` (a silver key held twice). Run twice per table: on the
    versions table keyed on the version key, and on the current table keyed on `id` against
    truth's latest version per id, skipping ids whose latest truth version is still inside the
    window. 16 tests.
  - `truth_residuals_at_most` (assertion 4's counts): the share of matched rows keeping one
    residual class in one column is at most a threshold from the spec. 4 tests.
- **Residual classes, from the spec's corruption section:** null injection gives `null`
  (silver null, truth not), at most the injection rate (`transactions.merchant_id` 0.003,
  `users.email` 0.001); whitespace-and-case noise gives `case` (equal ignoring case), at most
  the rate x the share of case variants (2 of 5) x 1.5 (`merchants.name` 0.012; expected 0.008,
  1.5 leaves room for sampling noise at ~5,000 merchants while a broken whitespace fix, 2.5x,
  still fails); descriptor noise (`transactions.merchant_name`, rebuilt from `merchants.name`
  via `merchant_id`) inherits both: `null` with `merchant_id`'s threshold, and `case` without a
  threshold of its own, since its count follows how often each case-noisy merchant is used.
  The generator takes a descriptor's source from the spec (the `_id` column that `references`
  the named table) and fails if it isn't there, so a spec change can't quietly widen what's
  allowed. Every other column must match exactly.
- **The `null` limit is a ceiling, not the expected count:** filling leaves far fewer nulls than
  were injected (13 of about 4,900 `merchant_id` nulls at scale 0.1), so a broken fill would
  sit near the limit and might pass. The exact check on the fill is silver's
  `filled_across_versions` (slice 3), which fails on any key that mixes a value and a null;
  reconciliation only bounds what reaches truth. A tighter limit would need the share of keys
  with a single version, which the spec doesn't give.
- **Choices made here:**
  - *The last landing day* is `max(_landing_date)` of `transactions_versions` (transactions land
    every day). Truth is read up to that day only, so truth uploaded ahead of silver isn't
    counted missing. One day for all tables: a sparse table like `merchants` is held to the
    same day, which is stronger than its own stale watermark.
  - *Timestamps compared at milliseconds* (slice 1's finding): silver's are truncated with
    `date_trunc('millisecond', ...)`, which matches how Athena reads truth's (it truncates:
    `.956815` reads as `.956`), on the join key too.
  - *Truth exists only under the reconcile targets:* `dbt_project.yml` enables the `truth`
    source and the tests under `models/truth/` only when the target name starts with
    `reconcile`, and tags the tests `truth`. Under `dev` and `prod` no node reads truth, so no
    selector (`dbt build -s transactions_versions+` included, which would otherwise pick up a
    test attached to the model) can reach it. IAM remains the guarantee; this keeps it from
    being exercised by accident. Rejected: a default selector excluding `tag:truth` (any
    explicit `--select` bypasses it).
  - *A `reconcile_dev` target* (checks `_dev`; `reconcile` checks prod, as D9's daily chain
    needs): `generate_schema_name` treats `reconcile` like `prod`. D9 listed three targets;
    this is the fourth, for the same reason `dev` exists.
  - *`--no-populate-cache`:* before running, dbt lists every database in the graph to fill
    its relation cache, including `lhs_staging*`, which `lhs-reconcile` can't read (and
    `--cache-selected-only` still lists it). The tests introspect only the tables they
    compare, so the reconcile command skips the cache rather than widening the role.
  - *The case tolerance (1.5) lives in the generator, not the spec:* the spec describes the
    data the simulator emits (rates, variants); the tolerance is the test's allowance for
    sampling noise around the expected count, so it belongs with the test. The threshold
    itself is still computed from the spec's rate and variants, never copied.
  - *An empty selection must fail:* `dbt test --select tag:truth` selecting nothing only warns
    and exits 0 (for example if `models/truth/_truth.yml` were missing, as a too-broad
    `truth/` rule in `.gitignore` briefly made it). `dbt_run.sh reconcile` (slice 6) must fail
    when no truth test ran.
- **Done-when, checked 2026-11-14:**
  - `dbt test --target reconcile_dev --select tag:truth --no-populate-cache` under
    `lhs-reconcile`: 20 of 20 pass (about 1 minute, 4 threads), so all four assertions hold for
    every table at scale 0.1. The 48 truth `transactions` versions silver doesn't have are all
    from 2026-10-28 to 11-01 (inside the window); with the window set to 0 the same query
    returns exactly those 48 as `missing`;
  - residuals: `merchants.name` case 39 of 5,000 (0.78%, limit 1.2%); `transactions`
    `merchant_id` and `merchant_name` null 13 of 1,628,944 versions; `users.email` 0; 7,639
    `transactions_versions` rows (3,820 current) differ from truth only in `merchant_name` case;
  - a deliberately broken model (the version dedupe's `copy_rank = 1` filter removed, full
    refresh of `transactions_versions` and `transactions`): `truth_transactions_versions`
    fails with 3,213 `duplicate` keys, and `truth_transactions_current` still passes (only the
    latest copy is current), so a dedupe bug and a latest-per-key bug fail different tests
    (D2). Restored and rebuilt: checksum 4310910373080998372248 again;
  - under `lhs-dbt` (same command, `AWS_PROFILE=lhs-dbt`), every truth test errors on
    `glue:GetTable` on `lhs_truth`, so it is stopped at the catalog; under the `dev` target
    `tag:truth` selects nothing;
  - pytest: the generated `_truth.yml` matches the spec; every silver table is reconciled.

## As built: slice 5 (2026-11-14)

Against the same stack (scale 0.1, `dev` silver to 2026-11-01), `dev` target (`lhs_gold_dev`).

- **Models** (`models/gold/`, all Iceberg tables rebuilt each run, D8): `dim_account` (with its
  business entity), `dim_user`, `dim_card`, `dim_budget`, `dim_merchant`,
  `bridge_account_user`, `fct_transactions` (partitioned by `month(transaction_date)`, D6),
  `mart_budget_period_spend`, `mart_account_monthly_spend`.
- **Choices made here:**
  - *Dimension keys are the source's natural ids* (`<dim>_key` = the uuid), not surrogate
    integers. With type 1 dimensions rebuilt every run, a surrogate key would need a stable
    sequence across rebuilds (Athena has no identity columns; `row_number()` renumbers on
    every rebuild and would break anything holding old keys), and the uuids are already unique,
    stable and engine-neutral. A type 2 dimension, if one is added, gets a version key then.
    ([ADR 0020](adr/0020-gold-dimensions-keyed-on-natural-ids-with-an-unknown-member.md))
  - *An unknown member per dimension,* key `00000000-0000-0000-0000-000000000000` (a nil uuid
    can't collide with a generated one), labelled `Unknown`/`unknown`, flagged
    `is_unknown_member`. Fact rows whose id has no dimension row (a parent still in flight, D4)
    or no id at all (a residual null `merchant_id`) point there, so every fact joins with
    inner joins and no spend drops out. Because gold is rebuilt each run, a late parent
    resolves on the next run without a fix-up step.
  - *Refunds linked both ways:* `original_transaction_id` on the refund (the spec's column) and
    `refund_transaction_id` on the purchase, with a `unique` test (a refund is always in full,
    so at most one per purchase).
  - *Approved spend* is purchases not canceled (pending included, as the spec defines it),
    by `authorized_at`'s date; refunds don't restore it and are their own column
    (`refunded_amount`). The budget mart also splits it into `cleared_spend` and
    `pending_spend` (the business tests need that) and has `remaining_amount`.
  - *The account mart's credit limit is the one in effect at the end of the month,* from
    silver's `accounts_versions` (limits rise over time; type 1 `dim_account` has only today's).
    Grain account x month x merchant category; `credit_utilization` is the account's whole
    month against its limit.
  - *Windows from the spec, as dbt vars:* `max_delay_days` (5, the maximum arrival delay) and
    `max_settle_days` (3, the larger of `clear_days` and `cancel_days`) in `dbt_project.yml`,
    pinned to `platforms.yml` by pytest. Two vars don't justify generating gold's properties
    file the way silver's is.
- **Business tests** (`data_tests/gold/`, the simulator's rules, ADR 0005):
  - `budget_period_spend_within_amount` and `card_period_spend_within_limit`: approved spend per
    period never exceeds the budget's amount or the card's `spend_limit`. A period that ended
    more than 8 days (delay + settle) before the last landing day has every final status
    landed, so approved spend is held to the limit. In a later period a pending purchase may
    still be canceled, so only cleared spend is checked there.
  - `purchases_canceled_iff_over_limit`: reproduces the rule. A purchase is canceled **if and
    only if** the earlier days' approved spend in its period, plus every attempt earlier that
    day (canceled or not), plus itself exceeds the budget's amount or the card's limit. It
    checks both directions, for purchases from 8 or more days before the last landing day (a
    purchase on day L−8 has its final status by L−5 and that lands by L). A purchase whose
    check can't be computed (its budget is the unknown member) fails rather than passing.
  - `no_transactions_while_account_inactive`: point in time, the account's version valid at
    `authorized_at` in `accounts_versions` exists and is `active` (transactions from the last
    5 days skipped: a return from suspension may not have landed yet).
  - Model tests (`_gold.yml`): `unique`/`not_null` on every dimension key and the fact's id;
    `same_row_count` (the fact against silver `transactions`); per fact key `not_null`,
    `relationships` to its dimension and `dimension_key_resolved` (the unknown member only for
    a null source id or a row from the last 5 days); `relationships` from a refund's
    `original_transaction_id` to the fact's `transaction_id` (no window: a refund comes days
    after its purchase cleared); grain uniqueness on both marts; `not_null` on the account
    mart's `credit_limit` for every real account.
- **Done-when, checked 2026-11-14:**
  - `dbt build --vars '{to_date: "2026-11-01"}'`: 158 of 158 pass (8 incremental, 17 table and
    8 view models, 121 data tests, 4 unit tests), about 4 minutes 45 s; gold alone about 85 s;
  - `fct_transactions` 814,988 rows = silver `transactions` 814,988; every fact row has every
    dimension key: 9 rows on the unknown merchant (exactly slice 3's 9 current transactions
    with a residual null `merchant_id`), 0 on any other unknown member, so 0 orphans outside
    the window; 21,658 refunds, each linked to its purchase;
  - business tests pass, and they do test something: 786,177 purchases (39,118 canceled)
    checked by the cancel rule, 16,263 of 17,203 budget periods closed, with the highest
    closed-period utilization exactly 1.00 (the limit binds), 810,498 transactions checked
    against their account's status;
  - the cancel test catches a wrong rule (the test's query with one change, counting
    mismatches): ignoring card limits, 21,386; within a day counting only approved earlier
    attempts instead of every attempt, 5,677; `>=` instead of `>`, 1 (a purchase exactly at
    the limit). It passes only with the simulator's exact rule;
  - pytest: the windows match the spec; every gold model has properties; every fact key has
    its three tests.
- **Added after the done-when check** (from review): the refund `relationships` test, the
  account mart's `credit_limit` `not_null`, and the cancel test's failure on an uncomputable
  check (160 nodes in a full build). Checked 2026-11-14 with
  `dbt build --select path:models/gold --vars '{to_date: "2026-11-01"}'`: 55 of 55 pass
  (9 table models, 46 data tests), about 1 minute 52 s.
- **Not in this slice:** silver's `relationships` warnings with the orphan window (slice 3's
  note): gold's `dimension_key_resolved` covers the fact's keys; the dimension-to-dimension
  links (a card's budget, a budget's owner) are not tested.

## As built: slice 6 (2026-11-14 to 2026-11-15)

Against the prod databases (`lhs_silver`, `lhs_gold`) for the first time, scale 0.1.

- **`scripts/dbt_run.sh`** (D9): `day D`, `backfill [D]`, `reconcile`, `maintain`; bash,
  `set -euo pipefail`, shellcheck clean. Credentials come from the caller (`AWS_PROFILE`), the
  account id from `sts`; `DBT_TARGET` is `prod` (default) or `dev`, and `reconcile` uses
  `reconcile` or `reconcile_dev` to match. Each run has its own dbt target and log folders;
  after every run, failed ones included, `run_results.json` and `manifest.json` go to
  `s3://lhs-<acct>-ops/dbt/<date>/<command>-<UTC time>/` (`<date>` is D for `day`, otherwise
  today in UTC) and the script exits with dbt's status. `reconcile` fails when no truth test
  ran (slice 4's empty-selection note). `backfill D` passes `to_date` (D9's bounds); without D
  it reads every landing day.
- **Choices made here:**
  - *Pipeline runs skip dbt unit tests* (`--exclude-resource-type unit_test`, beside
    `--exclude tag:truth`). Found on the first prod backfill: the incremental unit test of
    `transactions_versions` (with a `this` fixture) runs before its model, and in empty databases
    it can't read the model's columns, so the first build failed. Unit tests check model logic
    against fixtures, which is development's job; they still run in `dbt build` on the dev
    target. This is dbt's own advice (unit tests in development and CI, not production).
  - *Artifacts are write-only for both roles:* `lhs-dbt` and `lhs-reconcile` each get
    `s3:PutObject` on `ops/dbt/*` and nothing else there (Terraform, applied with the owner's OK:
    0 added, 3 changed, the third the bronze spec copy pending since slice 3). `lhs-reconcile`
    now writes one more thing than its Athena results, still nothing in a data bucket.
- **`dbt run-operation maintain`** (`macros/maintain.sql`, D6): for every silver and gold table
  (models materialized `table` or `incremental` under `models/silver` and `models/gold`, or a
  `tables` list): set `vacuum_min_snapshots_to_keep` 1 and `vacuum_max_snapshot_age_seconds`
  604800 (7 days, as bronze), and on versions tables `optimize_rewrite_delete_file_threshold` 1;
  row count and checksum over every column (fingerprint's row hash, now shared as
  `table_checksum`); `OPTIMIZE ... REWRITE DATA USING BIN_PACK` on the versions tables (the
  incremental models); `VACUUM` on every table; row count and checksum again. Any difference
  fails the run after every table has been checked.
  - *Delete-file threshold 1:* Athena's default (2) skips a data file with fewer than two delete
    files, and one daily merge leaves one per data file it touches, so at this size the merges'
    deletes would rarely be folded in.
  - *Orphan age:* Athena's `VACUUM` removes orphan files older than
    `vacuum_max_snapshot_age_seconds`, so the 7-day age also protects a merge in flight (bronze
    uses 3 days for orphans; Athena has no separate setting).
  - *File counts come from the current snapshot's summary* (`total-data-files`,
    `total-delete-files` in `$snapshots`), not `$files`: in Athena `$files` lists data files
    only, so the first run reported 0 delete files where the snapshots show 5.
  - *`fingerprint_all`* fingerprints every maintained table in one call, with `exclude` for the
    rebuild comparison below.
- **Simulator state:** `sim_run.sh day 2026-11-02` first refused the 2026-11-01 snapshot, saved
  before slice 3's spec change (`values:` lists), as the simulator should. A new backfill to
  2026-11-01 (owner's OK) produced byte-identical landing and truth (all 18,680 files' MD5s equal
  the S3 ETags), so only `ops/state` was replaced and bronze and silver stayed.
- **Done-when, checked 2026-11-14 and 15:**
  - `dbt_run.sh backfill 2026-11-01` in prod: 156 of 156 (8 incremental, 17 table and 8 view
    models, 123 data tests), about 4 minutes; `reconcile`: 20 of 20;
  - two days through the whole chain: `sim_run.sh day`, `lhs-bronze-day`, `dbt_run.sh day`
    for 2026-11-02 (156 of 156, about 4.5 minutes), then `reconcile` passes (20 of 20);
  - catch-up: 2026-11-03 and 11-04 simulated and loaded to bronze, dbt skipped on 11-03;
    `dbt_run.sh day 2026-11-04` read both days (`transactions_versions` gained 1,930 versions
    landed on 11-03 and 2,222 on 11-04) and `reconcile` passes;
  - a rerun of an earlier day: `dbt_run.sh day 2026-11-03` (below the watermark) left all 25
    silver and gold tables' row counts and checksums unchanged (gold rebuilt to the same data);
  - artifacts for every run under `ops/dbt/`, including the failed first backfill's;
  - shellcheck passes (`dbt_run.sh` and `sim_run.sh`);
  - maintenance in prod: every table's rows and checksum unchanged. `transactions_versions` went
    from 87 data files and 5 delete files (backfill plus two merges, per its snapshots) to 83
    and 0: one file per month partition, the floor for this layout; the other versions tables
    from 4 to 6 files to 1. About 4 minutes for 25 tables. A second run finds nothing to
    rewrite;
  - teardown drill (owner's OK): `terraform destroy` (58), `apply` (58, then `plan` empty),
    `sim_run.sh backfill --scale 0.1 --as-of 2026-11-04`, `lhs-bronze-backfill` (662 s),
    `dbt_run.sh backfill` (156 of 156, about 3 minutes), `reconcile` (20 of 20). All 25 silver
    and gold fingerprints, excluding bronze's per-load lineage `_ingested_at` and `_run_id`,
    equal those of the daily chain before the destroy (`transactions_versions` 1,635,008 rows,
    checksum 127787079640283057979; `fct_transactions` 818,737 rows). So the daily chain, with
    catch-up, a rerun and maintenance, gives the same silver and gold as one backfill.
- **Operational notes:** after the roles are recreated, the CLI's cached assumed-role
  credentials for `lhs-dbt` and `lhs-reconcile` are invalid (`InvalidClientTokenId`); delete
  their entries in `~/.aws/cli/cache` (or wait for them to expire). Starting `lhs-bronze-day`
  right after a run reports `SUCCEEDED` can briefly hit `ConcurrentRunsExceededException`; a
  retry a few seconds later works (Airflow's retries cover it).
- **Torn down** after the slice (2026-11-15, owner's OK): `terraform destroy`, 58 resources.

## ADRs to write

- [0015](adr/0015-dbt-runs-on-athena-with-dbt-athena.md): dbt runs on Athena with dbt-athena
  (D1), and why not dbt-glue or dbt-spark in a Glue job. Written.
- [0016](adr/0016-silver-is-a-version-log-plus-current-state-on-a-landing-date-watermark.md):
  Silver is a deduplicated version log plus current state, incremental on the `_landing_date`
  watermark (D2, D3, D4's two general rules, D9's bounds for a day). Written.
- [0017](adr/0017-reconciliation-reads-truth-through-a-test-only-role-and-dbt-target.md):
  Reconciliation reads truth through a test-only role and dbt target (D7); a new ADR that
  extends ADR 0010 rather than an amendment to it. Written.
- [0018](adr/0018-each-iceberg-layer-is-maintained-by-the-engine-that-writes-it.md): Each
  Iceberg layer is maintained by the engine that writes it (D6): Spark for bronze, Athena for
  silver and gold. Written.
- [0019](adr/0019-silver-timestamps-are-zone-less-utc-at-microseconds.md): Silver and gold
  timestamps are zone-less UTC at microseconds, converted in silver, because of Athena's limits
  on Iceberg and view timestamp types (found in slice 2). Written.
- [0020](adr/0020-gold-dimensions-keyed-on-natural-ids-with-an-unknown-member.md): Gold
  dimensions are keyed on the source's natural ids, with an unknown member, not surrogate keys
  (slice 5). Written.

## Out of scope for this phase

- Airflow itself (only D9's script and contract), and CI.
- Read access for Snowflake, Databricks and MotherDuck; Lake Formation.
- A semantic layer or metrics definitions; BI dashboards.
- Type 2 dimensions beyond what D8's marts need.
- Streaming (phase 2) and data contracts beyond reading the spec (phase 3).
- Scale 1 and above; the AWS slices run at scale 0.1.

## Decisions for the owner

All decided on 2026-11-14:

- D1 (2026-11-14): dbt-athena on Athena engine v3; dbt-spark in a Glue job was the close
  second.
- D2 (2026-11-14): a `<table>_versions` table and a current table per source table; for the
  insert-only `merchants` and `business_entities`, current is a stored table too (first decided
  as a view, changed the same day: views can't be read by the other engines); the six
  changing tables' versions carry `valid_from`, `valid_to` and `is_current` from the start.
- D3 (2026-11-14): `merge` on the version key, reading bronze after each versions table's own
  `max(_landing_date)` (no lookback; a rerun of an older day re-reads it, D9); validity
  stored and recomputed for every touched key; all eight current tables rebuilt each run;
  `--full-refresh` as the backfill and after any change to past days; no microbatch.
- D4 (2026-11-14): one row per version key, first arrival wins among copies; order by
  `updated_at`, never `_op` (ties: `update` after `insert`, then `_landing_date`, and a `unique`
  test); no foreign-key enforcement in silver (warnings outside a 5-day window, unknown members
  in gold); merchant name from `merchant_id`, in silver, raw string kept; immutable attributes
  filled across versions in the versions table; `merchants.name` trimmed and collapsed, case
  kept, reconciled case-insensitively (case recovery from transactions is a stretch goal).
- D5 (2026-11-14): dbt tests with severities; accepted values generated from `platforms.yml`
  into checked-in YAML, kept in sync by a pytest check; residual thresholds from the spec's
  rates; no quarantine tables.
- D6 (2026-11-14): `month(updated_at)` for `transactions_versions`, `month(transaction_date)`
  for current `transactions` and `fct_transactions`, everything else unpartitioned; silver and
  gold maintained by Athena (`OPTIMIZE`, `VACUUM`) from a dbt macro, weekly, with bronze's guards
  ported to SQL; bronze keeps its Spark maintenance job; format version 2.
- D7 (2026-11-14): `lhs_silver`, `lhs_gold`, `lhs_staging` (staging views), `_dev` twins and
  `lhs_truth` (Terraform-owned external tables with partition projection); roles `lhs-dbt` and
  test-only `lhs-reconcile`, each with its own Athena workgroup; reconciliation as dbt tests
  under a `reconcile` target, four assertions, 5-day held-row window.
- D8 (2026-11-14): Kimball star with type 1 dimensions, `fct_transactions`,
  `mart_budget_period_spend` and `mart_account_monthly_spend`, all tables rebuilt each run;
  the simulator's rules as business tests, point-in-time ones joined to silver versions.
- D9 (2026-11-14): `scripts/dbt_run.sh day D | backfill | reconcile | maintain`; `day D` reads
  min(W+1, D) to D per model; reconciliation its own command and Airflow task under
  `lhs-reconcile`; artifacts to `ops/dbt/<date>/<run id>/`; credentials from the caller,
  `profiles.yml` targets `prod`, `dev`, `reconcile`; how Airflow runs it is deferred.
