# ADR 0024: Reconcile reads each truth table once, through its own copy

- Status: Accepted by the owner, 2026-11-26 (amends ADR 0017, decisions 2 and 3)
- Date: 2026-11-26

## Context

The showcase week (Airflow slice 5, [docs/showcase-week.md](../showcase-week.md)) cost about
$0.48 a day gross, and $0.40 of that was S3 LIST requests. S3 server access logs traced all of
them to `reconcile`: on 2026-11-25, 82,915 LISTs on the truth bucket by `lhs-reconcile` through
Athena, in two minutes.

The truth tables use partition projection on `dt` from the spec's first day to NOW (ADR 0017,
decision 1). A query over the whole history, which every truth test is, makes Athena list each
projected day's prefix, empty or not: 2,521 per table on 11-25, of which only 9,479 of the
20,166 hold data (`merchants`: 1 of 2,521). Empty prefixes are listed about twice per scan. The
20 truth tests read the eight tables 2 to 4 times each, so the same prefixes were listed 3 to 6
times. The cost grows with the days simulated, not with scale, which is why the estimate missed
it.

## Decision

1. **Each reconcile copies each truth table once:** a dbt model `truth_<table>` per truth table
   (generated from `platforms.yml`, like the tests), `select * from` the truth source up to the
   last landing day. The truth tests are attached to these copies instead of the sources, so
   they scan small, unpartitioned parquet instead of the projected tables.
2. **The copies are scratch Hive parquet tables,** dropped and recreated every run, in Glue
   databases `lhs_reconcile` (reconcile target) and `lhs_reconcile_dev` (reconcile_dev), which
   Terraform creates; dbt creates the tables, as for silver and gold.
3. **Their data sits in `lhs-reconcile`'s own Athena results,** under
   `ops/athena/reconcile/tables/`. The workgroup enforces its result location (ADR 0017), and in
   such a workgroup Athena writes a Hive CTAS there rather than at a location the query names,
   so dbt sets none. No other role can read that prefix, so the copies are as unreachable to the
   pipeline as truth itself (ADR 0010), and the `ops/athena/` lifecycle rule (7 days) cleans up
   anything a failed run leaves.
4. **`lhs-reconcile` may now write, but only the copies:** Glue create, update and delete on
   tables in the two copy databases, and S3 delete under `ops/athena/reconcile/tables/`
   (dbt-athena drops a Hive table by deleting its files; it already could write its results). It
   still can't write silver, gold, truth or any other table. This replaces ADR 0017's "writes
   nothing but its own Athena query results".
5. **`dbt_run.sh reconcile` runs `dbt build --select tag:truth`** (copies, then tests) instead of
   `dbt test`; the copies are tagged `truth` and enabled only under the reconcile targets, so the
   pipeline's graph still has no node that reads truth.

## Alternatives considered

- **Monthly truth partitions:** about 30 times fewer LISTs, but the simulator would have to
  write the event day into the files and the truth layout (ADR 0011) would change, with a full
  rebuild.
- **Glue-registered partitions instead of projection:** Athena would list only the 9,479 real
  prefixes, about half. The upload step would have to register each new partition, which adds
  Glue permissions to the simulator writer.
- **Merging each table's tests into fewer queries, with no writes:** keeps `lhs-reconcile`
  read-only, but the current-row check needs its own scan, so tables would still be read twice:
  roughly 20% fewer LISTs, and coarser test results.
- **Copies in the truth bucket, under `reconcile/`:** the first version of this decision. Athena
  ignores (and dbt-athena drops) the location of a Hive CTAS in a workgroup that enforces its
  results, so the files went to the results prefix anyway; the truth-bucket grants were removed.
- **Iceberg copies:** a location is honoured and dbt can drop them with SQL, so no S3 delete
  grant, but dbt-athena replaces Iceberg tables through renames and keeps table versions, which a
  table that lives for one run doesn't need.
- **Copies in a new bucket or in the lakehouse bucket:** a new bucket adds a resource for
  scratch data. The lakehouse bucket is readable by roles that must never see truth.

## Consequences

- **Measured: 59% fewer LISTs, and the daily cost halved.** S3 access logs, truth bucket: 82,915
  LISTs and 29,850 GETs on 11-25 (before); 34,657, 34,124 and 33,914 LISTs and about 13,000 GETs
  on 11-27 to 11-29, the first three scheduled runs on the new image (pinned 2026-11-26 17:00
  UTC). Cost Explorer, gross: S3 from $0.403 to $0.175 a day, the whole account from about $0.47
  to $0.24; Athena unchanged at $0.014. The remaining LISTs are the single scan per table, which
  still lists each empty projected day about twice; Glue-registered partitions (above) would
  remove most of them.
- `lhs-reconcile` is no longer read-only. The boundary that matters (the pipeline can't read the
  answer) is unchanged: `lhs-dbt` has no grant on the truth bucket, the copy databases or
  `lhs-reconcile`'s results.
- A reconcile writes the copies (about 1.7 M transactions rows at scale 0.1) and replaces them
  the next run; storage is a fraction of a cent a month. A failed run can leave files behind,
  which the lifecycle rule removes within a week.
- dbt's own time for reconcile is about 60 s (copies and tests); the ECS step still takes about
  2.5 minutes (143-156 s on 11-26 to 11-30, as before), because Fargate start-up and dbt's
  start-up dominate it. The change saves requests, not wall-clock time.
- The per-test scope is unchanged: the same 20 tests with the same names and assertions, run
  after their table's copy. A copy that fails to build skips its table's tests, and the run
  fails.
