# ADR 0037: Gold is a published interface, with enforced contracts

- Status: Accepted by the owner, 2026-12-07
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

## Alternatives considered

- **Tests only, as today:** they catch bad values, not a renamed or retyped column.
- **Hand-written contract files:** another copy of the column list to keep in step.

## Consequences

- A gold change that would break a reader fails twice before it ships: in CI (no version
  bump) and in `dbt build` (the declaration doesn't match).
- The ODCS files give readers outside dbt a standard, tool-readable description of gold.
- Running v1 and v2 of a model side by side (dbt model versions) is possible, but needed only
  when a gold table has more than one consumer to migrate.
