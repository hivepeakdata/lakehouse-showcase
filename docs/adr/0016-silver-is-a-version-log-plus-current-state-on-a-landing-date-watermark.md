# ADR 0016: Silver is a deduplicated version log plus current state, incremental on the `_landing_date` watermark

- Status: Accepted
- Date: 2026-11-14

## Context

Bronze keeps every landing row as it arrived (ADR 0014): a row is emitted on its creation day
(`insert`) and on every day a column changes (`update`, the full row), and ADR 0008's corruption
is still in it: exact duplicates within and across days, rows up to 5 days late, updates before
their inserts, children before parents, injected nulls, whitespace and case noise, raw statement
descriptors, and the `merchant_name` → `merchant_descriptor` rename. Nothing is ever
hard-deleted. Bronze replaces whole landing days with overwrite commits, so downstream can't read
it incrementally by Iceberg snapshot; it tracks progress by `_landing_date` instead (ADR 0014,
decision 7).

Silver has to undo what can be undone, count what can't, keep history (gold asks point-in-time
questions such as "was the account suspended when this transaction was authorized?"), and be
incremental, on dbt-athena, which has `merge` but no `insert_overwrite` for Iceberg (ADR 0015).
The design is in the [silver and gold design](../silver-gold-design.md), D2-D4 and D9.

## Decision

1. **Two silver tables per source table.** `<table>_versions` holds one row per distinct row
   version; `<table>` holds the current row per key. Dedupe and ordering happen once, when
   bronze rows become versions; current state is then "latest per key". It is the
   change-data-capture pattern: keep the change log, derive state from it.
2. **Versions carry stored validity columns** on the six changing tables: `valid_from` = the
   version's `updated_at`, `valid_to` = the next version's `updated_at` for the same key (null
   for the latest), `is_current` = `valid_to is null`. The versions tables are SCD2 tables of
   the source rows, and stay plain Iceberg (no views) so every query engine can read them.
3. **The version key** is primary key plus `updated_at` for the six changing tables, primary key
   alone for the insert-only `merchants` and `business_entities`. Among exact copies the earliest
   `_landing_date`, then `_source_file`, wins, so lineage points to the first arrival. Versions
   are ordered by `updated_at`, never by `_op`; a tie (none is expected) orders `update` after
   `insert`, then by `_landing_date`, and a `unique` test on the version key fails loudly.
4. **Incremental by a `_landing_date` watermark kept in the target table:**
   W = `max(_landing_date)` of each versions table, so there is no state outside the data. A run
   reads bronze (through staging) for new landing days, deduplicates on the version key, reads
   every existing version of each touched key, recomputes validity (and fills immutable
   attributes, rule 7) over old and new together, and `merge`s on the version key: new versions
   are inserted, an existing one is updated only when its `valid_to` or a filled attribute
   changed. A rerun of the same content writes nothing.
5. **No lookback window.** The watermark is on arrival, not event time: a row 5 days late belongs
   to the landing day it arrived on and is never missed. Lateness is an ordering problem, solved
   by `updated_at`, not a completeness problem. A late version arriving between two known ones
   updates its predecessor's `valid_to`; it can't overwrite newer state.
6. **Bounds for `dbt_run.sh day D`:** each model reads landing days from **min(W+1, D) to D**.
   A normal day (W = D−1) reads D; a catch-up (W < D−1) reads every missed day, so the watermark
   never jumps one; a rerun (W ≥ D) re-reads exactly D, which the idempotent merge makes safe.
   The upper bound means a run for a date always processes the same days, whatever bronze has
   done since.
7. **Fill immutable attributes across versions, never mutable ones.** `merchant_id`, `email`,
   `created_at` and similar don't change in the spec, so any non-null version of the key is the
   value, filled in the versions table; a status or limit is only ever taken from its own
   version.
8. **Silver never drops a row silently.** A row without a primary key fails a `not_null` test
   rather than being filtered out. Residual unrecoverable values (nulls left after filling,
   merchant names whose case can't be recovered) are counted by tests with thresholds from the
   spec's rates, so a change in a rate shows up as a failure.
9. **Current tables are stored tables rebuilt each run** from the versions tables (including the
   two insert-only tables, whose current table is a copy), so they can't drift from the log and
   current `transactions` can be partitioned by business date.
10. **The backfill, and any change to a model's logic or to past landing days that removes
    rows, is `--full-refresh`:** one `CREATE TABLE AS` per model over all of bronze, with
    validity computed by the same window function.

## Alternatives considered

- **Current state only, merged straight from bronze.** Half the tables, but dedupe, ordering and
  late-row logic all inside one merge, history gone, and with it the "versions equal truth's
  versions" reconciliation.
- **dbt snapshots on a current-state model.** Snapshots record changes they see between runs;
  the backfill delivers six years of changes in one run, so they would keep each row's final
  state and lose every intermediate version.
- **Validity computed in a view over an append-only versions table.** Much simpler SQL, but
  Athena views are stored in Athena's own dialect, which Snowflake, Databricks and DuckDB can't
  read. The same reason rules out views for current tables.
- **`microbatch` with `event_time = _landing_date`.** dbt-native day batches and `dbt retry`,
  but on Athena each batch is still a `merge` with the same no-delete limit, the backfill
  becomes ~2,500 daily queries, and the validity recompute would still be custom. It would have
  been the better fit on Spark with `insert_overwrite`.
- **An explicit run date as the only bound** (bronze's interface). Every missed day would need
  its own catch-up run; the watermark catches up by itself and D9's bounds still allow a
  targeted rerun.
- **A hash of all data columns as the dedupe key.** Catches the same copies, but two genuinely
  different versions with the same `updated_at` would both survive silently.
- **Full rebuild of silver every run.** Simplest and always exactly a function of bronze, but
  not incremental, which is half of what this phase is meant to show, and cost grows with
  history.

## Consequences

- Each model commits on its own and has its own watermark, so a failed run resumes each model
  where it stopped; gold is rebuilt every run and catches up on the next success.
- A `merge` can't delete: a rerun that removes rows (only possible after a spec or code change)
  needs `--full-refresh`. That is the rule, not a workaround.
- Until a late version lands, silver's history for that key is short a version; reconciliation
  allows a 5-day window for it (ADR 0017).
- Orphans (children before parents) are kept; foreign-key tests on silver are warnings outside
  the 5-day window, and gold joins to an "unknown" member.
- Every merge adds small files and delete files to the versions tables, so they need compaction
  (ADR 0018).
- Roughly double `transactions`' storage (most transactions have an insert and a clearing or
  cancelling update): tens of MB at scale 0.1.
