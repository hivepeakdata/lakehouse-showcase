# ADR 0017: Reconciliation reads truth through a test-only role and dbt target

- Status: Accepted (extends ADR 0010, decisions 3 and 4); decisions 2 and 3 amended by ADR 0024
  (lhs-reconcile writes its own truth copies; reconcile runs `dbt build --select tag:truth`);
  decision 1's partition projection replaced by registered partitions (ADR 0025)
- Date: 2026-11-14

## Context

The simulator writes a clean copy of every batch to the truth bucket, and ADR 0010 keeps it out
of reach of every pipeline role, so silver can't be built from the answer by accident. ADR 0010
also says a test role will read truth and the lakehouse, and that reconciliation must be able to
run from Airflow or CI, not only from a laptop.

Silver and gold are built by dbt on Athena (ADR 0015). Reconciliation needs a way to query truth
next to silver, an identity that may read truth, and a guarantee that the pipeline's own runs
never hold that identity ([silver and gold design](../silver-gold-design.md), D7, D9).

## Decision

1. **Truth is in the catalog as external tables.** Terraform creates a Glue database
   `lhs_truth` with one Hive-style parquet table per truth table, columns from `platforms.yml`
   (as bronze's schema is), and partition projection on `dt`, so no crawler or
   `MSCK REPAIR TABLE` is needed and a new day is queryable the moment it is uploaded.
2. **Two roles.** `lhs-dbt` (the pipeline) has no grant on the truth bucket or `lhs_truth`.
   `lhs-reconcile` (test-only) reads the truth bucket and `lhs_truth`, reads silver and gold,
   and writes nothing but its own Athena query results. Each has its own Athena workgroup with
   an enforced result location, so neither can read the other's results.
3. **Reconciliation is dbt tests tagged `truth`, run with a separate `reconcile` target** whose
   credentials are `lhs-reconcile`: `dbt test --select tag:truth --target reconcile`. The truth
   sources live in their own directory that the pipeline's selectors never reach. A model that
   `ref`s truth fails under `lhs-dbt` with access denied: IAM, not convention, enforces ADR 0010.
4. **Reconciliation is its own command and orchestration step** (`dbt_run.sh reconcile`, a
   separate Airflow task later), so the step that builds silver never holds credentials that can
   read truth. A failed reconciliation doesn't undo the day's silver; it reports divergence.
5. **What it asserts,** on data columns only (`_extracted_at` and `_batch_id` differ by design
   for late rows): every silver version is a truth version; every truth version at least 5 days
   older than the last landing day is in silver; silver's current row per key equals truth's
   latest version per key under the same 5-day rule; and the rows that differ do so only in the
   unrecoverable classes (ADR 0016, rule 8), within tolerance of the spec's rates. The 5-day
   window is the maximum arrival delay (ADR 0008), so held rows need not be read from the
   simulator's state.

## Alternatives considered

- **pytest reading truth parquet and silver (via Athena or pyiceberg) under `lhs-reconcile`.**
  Outside dbt, like the simulator's invariant tests, but a second test runner and SQL-free
  comparison code for what dbt tests express directly.
- **Local only: compare local truth with silver exported to the laptop.** No truth role at all,
  but breaks ADR 0010 decision 4.
- **Truth tables created by dbt (or a crawler) instead of Terraform.** dbt would need a role
  that can read truth during the pipeline's runs; a crawler adds a resource that runs and bills,
  where partition projection needs nothing.
- **One role with truth access and discipline in the selectors.** Simpler, but "the pipeline
  never read truth" would then be a claim about code, not a property of IAM.
- **An amendment to ADR 0010 instead of a new ADR.** ADR 0010 is about buckets; this decision
  adds a catalog database, a role, a workgroup and a dbt target, which reads better on its own.

## Consequences

- Two dbt targets and two CLI profiles (`lhs-dbt`, `lhs-reconcile`) to keep straight; the
  script picks neither, the caller's credentials decide (D9).
- Slice 1 proves the boundary before any model exists: the same Athena query on
  `lhs_truth.transactions` returns truth's row count under `lhs-reconcile` and is denied under
  `lhs-dbt`.
- A passing reconciliation is evidence that silver was built from landing alone, because the
  identity that built it could not have read the answer.
- Truth's schema follows the spec: a spec change shows in `terraform plan` as changed truth
  tables, as it does for bronze's uploaded spec.
