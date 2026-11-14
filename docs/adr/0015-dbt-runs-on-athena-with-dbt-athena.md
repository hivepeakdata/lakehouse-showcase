# ADR 0015: dbt runs on Athena with dbt-athena

- Status: Accepted
- Date: 2026-11-14

## Context

Silver and gold are built with dbt from bronze's Iceberg tables in the Glue Data Catalog
([silver and gold design](../silver-gold-design.md), D1). dbt needs an engine in AWS that can
write Iceberg tables into the same catalog, that Airflow can call later, and that costs nothing
while the stack is idle or destroyed (ADR 0012). At scale 0.1 a daily run touches a few hundred
MB at most, so every option costs cents; the choice is about what has to be run, how the
development loop works, and how it reads in an interview.

Bronze already runs on Spark (Glue 6.0 jobs, ADR 0013), so "the same engine as bronze" was a
real argument.

## Decision

1. **dbt Core with the dbt-athena adapter, on Athena engine version 3** (Trino SQL). Silver and
   gold tables are Iceberg (`table_type='iceberg'`, format version 2) in the Glue Data Catalog,
   next to bronze.
2. **Nothing runs between queries.** Athena is serverless and bills per data scanned ($5/TB,
   10 MB minimum per query); there are no sessions, clusters or packaged jobs. dbt itself runs
   wherever the caller runs it (the laptop now, Airflow later) and only submits SQL.
3. **The development loop runs in AWS:** a `dev` target writes to `_dev` databases
   (`lhs_silver_dev`, ...), so a half-finished model never replaces a demo table; dbt unit tests
   cover the SQL logic with fixtures, also executed by Athena.
4. **Athena's limits are designed around, not discovered:** no `insert_overwrite` for Iceberg
   (silver merges on a version key instead, ADR 0016), and at most 100 partitions per
   `CREATE TABLE AS` or `INSERT` (silver partitions monthly: 83 months from 2020-01, the limit
   is reached in 2028-05, and the escape then is `force_batch` or yearly partitions).
5. **dbt-core and dbt-athena versions are pinned** in the `dbt/` uv project (slice 2), which
   also records who maintains the adapter at that point. The dbt Fusion engine is not used.

## Alternatives considered

- **dbt-spark with `method: session` inside a Glue 6.0 job** (and under local PySpark for
  tests). The close second: one engine and dialect with bronze, `insert_overwrite` for a
  bronze-style "replace landing day D", and dbt builds and unit tests that run network-free,
  exactly like bronze's tests. Rejected because dbt in-process inside a Glue job is not a
  documented pattern (dbt installed on every run, `target/` artifacts copied by hand, logs mixed
  with Spark's), every run pays Glue start-up (~50 s), and most dbt-on-Spark users are on
  dbt-databricks rather than dbt-spark.
- **dbt-glue (Glue interactive sessions, Spark SQL).** The same Spark as the option above
  without local runs, on a community-maintained adapter whose documentation still names Glue
  2.0/3.0 and no Glue 5.x or 6.0; 2 DPU minimum and a minute of start-up per session, plus
  `iam:PassRole` and session permissions.
- **dbt-duckdb writing Iceberg.** Fast and local, but writing Iceberg into the Glue catalog from
  DuckDB is not mature enough to rely on, and DuckDB is a query engine in this project
  (MotherDuck), not a writer.

## Consequences

- Two SQL dialects: Spark for bronze, Trino for silver and gold. Iceberg in one catalog is what
  lets them share tables; this is a normal lakehouse shape and a deliberate interview point.
- CLAUDE.md's "tests run with no network" rule covers pytest (the simulator, bronze, the
  generated accepted-values check), not dbt: every `dbt build` and dbt unit test needs the
  stack applied and AWS credentials.
- Athena writes row-level changes from `MERGE` as delete files, so silver needs compaction,
  which Athena itself provides (`OPTIMIZE`, `VACUUM`; ADR 0018).
- The pipeline needs a role (`lhs-dbt`) and an Athena workgroup with an enforced result location
  and a bytes-scanned cutoff per query, the cost guard that replaces bronze's job timeouts.
- Interview framing: the option with the least to run, the same argument as ADR 0013, with the
  lost local loop named and paid for with a dev target.
