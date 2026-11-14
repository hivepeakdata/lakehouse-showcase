# ADR 0019: Silver and gold timestamps are zone-less UTC at microseconds, converted in silver

- Status: Accepted
- Date: 2026-11-14

## Context

Every timestamp in the project is UTC (CLAUDE.md). Bronze keeps the landing types unchanged
(ADR 0014): Spark writes them as Iceberg `timestamptz`, which Athena reads as
`timestamp(6) with time zone`, at microseconds.

Silver and gold are written by Athena through dbt (ADR 0015), and slice 2 of the
[silver and gold design](../silver-gold-design.md) found three limits that decide what type a
timestamp can have on the way from bronze to silver:

1. **Athena creates only zone-less Iceberg timestamps.** Its docs: only Iceberg `timestamp`
   (without time zone) is supported in DDL such as `CREATE TABLE`, though every timestamp type
   can be queried. So a silver table can't keep bronze's `timestamptz`.
2. **Iceberg tables in Athena need `timestamp(6)`.** A CTAS with a plain (millisecond)
   `timestamp` fails with "Timestamp precision (3) not supported for Iceberg"; the documented
   workaround is to cast to `timestamp(6)`.
3. **Athena views can't declare `timestamp(6)`.** A view's columns are stored in the Glue
   catalog as Hive types, and creating the staging view with the cast failed with "Unsupported
   Hive type: timestamp(6)". A view that passes bronze's column through unchanged works, and
   keeps `timestamp(6) with time zone`.

Staging models are views in `lhs_staging` (D7), and silver reads them.

## Decision

1. **Silver and gold store timestamps as Iceberg `timestamp` (no zone) at microseconds, holding
   UTC values.** The type says nothing about the zone, so the zone is a project rule (every
   timestamp is UTC) instead of part of the type.
2. **Staging passes bronze's timestamps through unchanged.** The views do no timestamp casts,
   so they expose `timestamp(6) with time zone`, as bronze does.
3. **Silver converts once, where it reads staging:**
   `cast(<column> at time zone 'UTC' as timestamp(6))`. A macro, `utc_select`, writes the
   select list and converts every column whose type is a timestamp, chosen by the column's type
   in the catalog, not by a hand-kept list. A timestamp column added to `platforms.yml` is
   converted without touching the models.
4. **Silver keeps bronze's microseconds.** Nothing between landing and silver drops precision,
   so `updated_at`, which is part of every version key (ADR 0016), stays exactly as upstream
   sent it.

## Alternatives considered

- **Cast to a plain `timestamp` in the staging views.** The views would build, and staging would
  do all the typing as the design first said. Rejected: Athena's plain `timestamp` has
  millisecond precision, so every timestamp would lose its microseconds. Two versions of one
  row less than a millisecond apart would then share a version key, and silver would no longer
  equal bronze. The CTAS would also still need `timestamp(6)`.
- **Keep `timestamptz` in silver.** The closest to bronze, and other engines would see the zone
  in the type. Not possible: Athena can't create zoned Iceberg columns (limit 1).
- **Store timestamps as strings or epoch microseconds (`bigint`).** Lossless and readable by
  every engine. Rejected: every consumer would have to convert, date functions and Iceberg's
  `month()` partitioning would need a timestamp anyway, and the tables would stop describing
  their own data.
- **Make staging ephemeral, so dbt inlines it into silver and no view exists.** That avoids the
  view limit. Rejected in D7: staging could then be neither queried nor tested on its own, and
  slice 2's `copies_identical` test runs on staging.
- **Change bronze to write zone-less timestamps.** Silver could then read them unchanged.
  Rejected: bronze keeps landing types unchanged (ADR 0014), and bronze is settled. Fixing an
  Athena limit there would push one engine's constraint into the layer that is meant to stay
  raw.

## Consequences

- **The same column has different types in bronze (`timestamptz`) and silver (`timestamp`).**
  Values are equal in UTC. Anyone reading both has to know this, and the model descriptions say
  so.
- **The other engines read silver and gold timestamps without a zone** (Snowflake and
  Databricks as `TIMESTAMP_NTZ`, DuckDB as `TIMESTAMP`). Queries in those engines must treat
  them as UTC. The engine-access phase documents this for each engine.
- **Staging views expose zoned timestamps.** A query on staging while debugging shows
  `with time zone` values, unlike silver.
- **Every silver model that reads staging selects through `utc_select`.** A model that skips it
  hands Athena a zoned timestamp to create, which limit 1 rules out, so the mistake shows up
  when the table is built, not in the data.
- **Reconciliation compares timestamps at milliseconds.** Truth's external Hive tables are read
  at millisecond precision (slice 1 finding), while silver keeps microseconds. So the truth
  tests truncate silver to match (slice 4), not the other way round.
