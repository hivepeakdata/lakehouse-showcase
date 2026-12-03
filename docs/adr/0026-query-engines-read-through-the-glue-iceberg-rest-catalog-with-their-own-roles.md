# ADR 0026: Query engines read silver and gold through the Glue Iceberg REST catalog, each with its own read-only role

- Status: Accepted by the owner, 2026-11-30
- Date: 2026-11-30

## Context

Phase 1's "Query anywhere" item has Snowflake, Databricks and MotherDuck read the same Iceberg
tables that dbt builds on Athena, with no copy ([MotherDuck design](../motherduck-design.md), the
first of the three). Silver and gold are Iceberg v2 tables in the Glue catalog, never views,
because other engines can't read Athena views (silver-gold D3, D7).

Three facts shape how an outside engine should find and read them (read 2026-11-30):

- **Only Glue knows which metadata file is current.** dbt-athena rebuilds each gold table and
  each current silver table in a new `<uuid>` directory every run, and Athena writes no
  `version-hint.text`. An engine given file paths would be stale after the next run.
- **The `_versions` tables carry positional delete files** between weekly compactions (Athena's
  `MERGE` is merge-on-read), so a reader must apply them.
- **Lake Formation is off in practice:** no administrators, no registered locations,
  `IAM_ALLOWED_PRINCIPALS` the default. Every existing role is authorised by IAM alone.

ADR 0009 already says each engine gets its own role in the member account, and ADR 0018 that each
Iceberg layer is maintained by the engine that writes it.

## Decision

1. **Engines find tables through the Glue Iceberg REST endpoint**
   (`glue.us-west-2.amazonaws.com/iceberg`), signed with SigV4. Each read resolves the table's
   current metadata through Glue, the pointer Athena commits, so an engine sees each day as soon
   as dbt commits it. No engine is given file paths. MotherDuck attaches it as a persisted
   Iceberg database; plain DuckDB uses the same `ATTACH`.
2. **One read-only IAM role per engine** in `terraform/lakehouse` (`lhs-motherduck` first), all
   attaching **one shared read policy document**:
   - Glue `GetCatalog`, `GetDatabase`, `GetDatabases`, `GetTable`, `GetTables` on the catalog,
     `lhs_silver`, `lhs_gold` and their tables (`table/lhs_silver/*`, so `_dev` is excluded);
   - S3 `GetObject` on `lhs-<acct>-lakehouse/warehouse/lhs_silver/*` and
     `warehouse/lhs_gold/*`.
   Engines differ only in their trust policies.
3. **Engines never write.** The policy has no Glue write action and no S3 write, so no outside
   engine can commit to a table, whatever its Iceberg support allows (ADR 0018).
4. **Nothing else is granted:** not truth or the truth copies (ADR 0010, 0017, 0024), bronze,
   landing, ops, staging, the `_dev` databases or Athena. Each engine's first slice proves the
   denials with IAM simulation and real denied reads.
5. **IAM only; Lake Formation is deferred** to phase 3, when column masking, credential vending
   or OAuth through AWS Sign-In needs it, with its own design.
6. **Proof of correctness is a cross-engine check:** an engine-neutral fingerprint (row count and
   an order-independent checksum over every column) of every silver and gold table, computed by
   Athena and by the engine at the same snapshots, must be equal.

## Alternatives considered

- **`iceberg_scan` on S3 metadata paths:** no catalog grant, but the paths change every run, and
  finding the current one means asking Glue anyway or guessing versions, which DuckDB's docs call
  unsafe. In MotherDuck it also runs on the client, not the hosted compute.
- **S3 Tables:** AWS-managed Iceberg with compaction, but silver and gold would have to move into
  table buckets: a change to a finished phase and to ADR 0018 for a reader's convenience.
- **Copying gold into each engine's storage:** fastest queries and no catalog access, but it is
  a copy, not the same tables, with a new writer and a second freshness lag. Kept as
  MotherDuck's fallback if its first slice fails.
- **One shared role for all engines:** fewer resources, but one engine's trust problem becomes
  every engine's, and one can't be revoked alone; contradicts ADR 0009.
- **Lake Formation grants now:** table and column grain, but turning it on means granting every
  existing role (Glue jobs, `lhs-dbt`, `lhs-reconcile`) explicitly, a change to finished phases
  while IAM can already express "these two databases".

## Consequences

- Adding Snowflake or Databricks is a role with a new trust policy and the same policy document;
  their design docs verify each vendor's Glue IRC integration.
- A query during the few minutes a daily run commits silver and then gold can see new silver with
  the previous gold, or fail on a dropped gold directory; the cross-engine check runs between
  runs, after the day's `done/<D>` marker.
- Without Lake Formation, Glue vends no S3 credentials; each engine signs S3 reads with its own
  role's credentials.
- `GetDatabases` may list every database's name to an engine; names are not data, and opening
  anything outside the two databases is denied.
- Database-level grain only, until phase 3.

## Amendment (2026-12-03, streaming slice 3)

The engine read policy also covers `lhs_stream` (`transaction_events`, `spend_by_minute`, and
slice 1's `gate_events`), so MotherDuck and DuckDB read the stream's tables as they read silver
and gold (streaming slice 3's done-when; [streaming design](../streaming-design.md)). Same
decision, one more database: read-only, prod only, no truth, bronze, landing or ops. Spark's
Iceberg catalog keeps that database's files under `warehouse/lhs_stream.db/`, so the policy maps
each database to its own prefix (`terraform/lakehouse/engines.tf`).
