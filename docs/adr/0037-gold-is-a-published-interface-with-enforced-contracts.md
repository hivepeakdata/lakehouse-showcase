# ADR 0037: Gold is a published interface, with enforced contracts

- Status: Accepted by the owner, 2026-12-07; decision 4 answered and amended 2026-12-07 (phase 3
  slice 2): dbt-athena enforces contracts with broad types only, so an exact-type test runs too
- Date: 2026-12-07

## Context

Gold is what other engines read: MotherDuck today, Snowflake and Databricks later. `_gold.yml`
declares columns and tests, but dbt doesn't enforce the declared names and types, so a model
change that renames or retypes a gold column is first noticed by a reader whose query fails.
Gold is not in `platforms.yml`; its declared columns are its own.

## Decision

1. **Every gold model has `contract: {enforced: true}`,** with names and types declared in
   `_gold.yml`. dbt refuses to build a gold table whose columns differ from the declaration.
2. **Gold models carry a `contract_version`,** under the same rules as the spec (ADR 0036),
   and `contract_diff.py` checks them in CI.
3. **One ODCS v3 file per gold table is generated** into `contracts/gold/`
   (`dbt/scripts/gen_contracts.py`): owner, version, columns and types, PII class (ADR 0038),
   and the freshness that the `done/` markers promise. CI fails if the files are out of date.
4. **To verify in phase 3's slice 2:** whether dbt-athena enforces model contracts on Iceberg
   tables (names and types; Athena enforces no constraints). If it doesn't, a generated test
   comparing `information_schema.columns` with the declaration takes its place, and this ADR is
   amended.

   **Answered (slice 2, 2026-12-07): partly.** dbt-athena 1.11.1 runs dbt's
   `assert_columns_equivalent` in `create_table_as` before the CTAS, for Iceberg and Hive
   alike, so a missing, extra or renamed column, or a column of another broad type, fails the
   build before any table is touched. Its `data_type_code_to_name` keeps only what precedes the
   first `(`, so `decimal(18,2)` and `decimal(38,2)` (or `timestamp(3)` and `timestamp(6)`)
   compare equal; dbt's docs say the same ("we only compare the broader type"). Constraints are
   unsupported (`CONSTRAINT_SUPPORT` is `NOT_SUPPORTED` for every kind). **Amendment:** the
   enforced contract stays, and the fallback test is added beside it for what it can't see:
   `contract_types_exact` (in `dbt/data_tests/generic/`), on every gold model, compares the built
   table's `information_schema.columns` with the declared `data_type`s, precision included,
   reading the declaration from the model's node so nothing is copied. A precision change then
   fails `dbt build` after the table is built rather than before: the table already has the
   new type when the test fails, but the run fails, writes no done marker (ADR 0023) and stops
   the line until the model or the contract is fixed. CI's contract diff catches the declared
   side of the same change before it ships. See [phase 3 design](../phase3-design.md), "As
   built: slice 2".

## Alternatives considered

- **Tests only, as today:** they catch bad values, not a renamed or retyped column.
- **Hand-written contract files:** another copy of the column list to keep in step.

## Consequences

- A gold change that would break a reader fails twice before it ships: in CI (no version
  bump) and in `dbt build` (the declaration doesn't match).
- The ODCS files give readers outside dbt a standard, tool-readable description of gold.
- Running v1 and v2 of a model side by side (dbt model versions) is possible, but needed only
  when a gold table has more than one consumer to migrate.
