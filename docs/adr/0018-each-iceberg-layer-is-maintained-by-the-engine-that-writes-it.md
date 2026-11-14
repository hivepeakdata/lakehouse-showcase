# ADR 0018: Each Iceberg layer is maintained by the engine that writes it

- Status: Accepted
- Date: 2026-11-14

## Context

Iceberg tables need maintenance: snapshot expiry (so storage is actually freed, ADR 0012),
orphan file removal, and compaction where writes leave many small files. Bronze already has its
own Spark maintenance job, `lhs-bronze-maintenance`, with guards CLAUDE.md requires: the row
count is unchanged, no referenced file is deleted, and a table compaction rewrote keeps its
data-column checksum (bronze design D6, ADR 0014 amendment).

Silver and gold are written by Athena through dbt (ADR 0015). Unlike bronze, where every
partition holds one file, every incremental `merge` adds small data files and delete files to
the silver versions tables (ADR 0016), so compaction finally has work to do. The question was
whether to extend the bronze job to silver and gold or maintain them with Athena
([silver and gold design](../silver-gold-design.md), D6).

## Decision

1. **The engine that writes a layer maintains it.** Spark writes and maintains bronze; Athena
   writes and maintains silver and gold. No table has two engines committing to it.
2. **Bronze keeps `lhs-bronze-maintenance` unchanged**, and `lhs-bronze` keeps its bronze-only
   permissions.
3. **Silver and gold are maintained by a dbt macro,** `dbt run-operation maintain`, run after
   the backfill and then weekly through `dbt_run.sh maintain`: `OPTIMIZE ... REWRITE DATA USING
   BIN_PACK` on the versions tables (where merges fragment) and `VACUUM` on every table
   (snapshot expiry and orphan removal in one statement). Retention is set per table through
   `vacuum_min_snapshots_to_keep` and `vacuum_max_snapshot_age_seconds`: 7 days of snapshots, as
   bronze.
4. **Bronze's guards, ported to SQL:** every table's row count is unchanged; on a table
   `OPTIMIZE` rewrote, a checksum over the data columns (a sum of `xxhash64` over each row) is
   unchanged; after `VACUUM`, the checksum query runs on every table and so reads every live
   data file, which fails the run if a file the current snapshot needs was removed. Any
   difference fails the run.
5. **Format version 2 everywhere**, as bronze, until every query engine reads v3. Nothing needs
   setting: Athena creates only v2 tables (checked in slice 2; first written here as "set in
   `table_properties`").

## Alternatives considered

- **Generalise the bronze maintenance job** to take a database list. One tool, guards already
  built, and Spark's `rewrite_data_files` handles delete files. Rejected: Spark would commit to
  tables Athena writes (fine for Iceberg, but two writers to reason about on every table), and
  `lhs-bronze` would need silver and gold prefixes and catalog grants.
- **`OPTIMIZE` as a post-hook on every incremental model.** Never fragmented, but rewrites more
  than it saves at this size on every run.
- **Glue managed table optimizers.** AWS runs them, but they are configured per table and the
  tables are created by dbt, not Terraform, and their timing is AWS's, which makes the teardown
  drill's before/after measurement unreliable (as in bronze D6). The production choice to
  switch to later.
- **Athena maintaining bronze too.** One implementation of the guards, but the bronze job is
  built and measured, and compaction has nothing to do there.

## Consequences

- The guard logic exists twice, in PySpark for bronze and in SQL for silver and gold. Accepted as
  the price of one writer per table and narrow roles.
- dbt owns the whole lifecycle of its tables: build, test, maintain. `lhs-dbt` needs
  `glue:UpdateTable` and S3 delete under silver and gold, which it has for `merge` anyway.
- Tables rebuilt each run (the current tables and gold) are rewritten whole, so they need only
  `VACUUM`; how dbt-athena swaps a rebuilt Iceberg table and what it leaves behind is checked in
  slice 2.
- Slice 6 measures the result where it can show: the data-file count of
  `transactions_versions` drops after maintenance, with row counts and checksums unchanged.
