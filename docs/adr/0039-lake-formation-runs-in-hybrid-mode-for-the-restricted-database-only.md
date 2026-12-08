# ADR 0039: Lake Formation runs in hybrid mode, for the restricted database only

- Status: Accepted by the owner, 2026-12-07; decision 5 amended and decision 6 answered in phase 3's
  slice 3 (2026-12-07, see "Amendment")
- Date: 2026-12-07

## Context

ADR 0038 protects PII without Lake Formation: IAM decides which tables each role can open.
ADR 0026 deferred Lake Formation to this phase. Turning it on account-wide means revoking
`IAM_ALLOWED_PRINCIPALS` and granting every role of every finished phase explicitly, and
through the Iceberg REST catalog it would still grant whole tables only. Hybrid access mode
lets chosen principals be governed by Lake Formation on chosen locations while every other
principal keeps IAM.

## Decision

1. **Only `lhs_gold_pii`'s S3 prefix is registered with Lake Formation, in hybrid mode.**
   Every other database and role is unchanged.
2. **LF-Tags come from the spec's `pii` classes** (ADR 0038): `pii=direct`, `pii=sensitive`.
3. **`lhs-pii-reader` is opted in and granted `pii=direct`** (names and emails, not EINs);
   **`lhs-finance`, a new role, is granted both.** Both read through Athena, which enforces
   Lake Formation column grants on Iceberg tables (engine v3).
4. **`lhs-dbt` keeps writing `lhs_gold_pii` through IAM,** not opted in.
5. **Lake Formation settings are Terraform resources in `terraform/lakehouse`,** so `destroy`
   removes them with the rest of the disposable root.
6. **To verify in phase 3's slice 3:** that hybrid mode behaves as above with dbt-athena's
   table replacements (the tags must survive a rebuild or be reapplied), and what `destroy`
   leaves. Any difference amends this ADR.

## Amendment (phase 3 slice 3, 2026-12-07)

Checked in AWS with the provider pinned in `terraform/lakehouse` (6.73):

- **Decision 5 is wrong as written: the data lake administrator is a runbook step, not a
  Terraform resource.** Lake Formation's settings are one account-level object. Deleting
  `aws_lakeformation_data_lake_settings` doesn't restore the defaults: the provider writes
  empty `CreateDatabaseDefaultPermissions` and `CreateTableDefaultPermissions` (and
  `CROSS_ACCOUNT_VERSION=1`). After a `destroy`, every database the next `apply` creates would
  be under Lake Formation without `IAM_ALLOWED_PRINCIPALS`, so every pipeline role would lose
  access: the opposite of decision 1. The owner adds the Identity Center admin role as data lake
  administrator once (`docs/runbooks/aws-account-setup.md`, step 11), keeping the IAM-only
  defaults. Everything else (registration, LF-Tag, grants, opt-ins) is in `terraform/lakehouse`.
- **What `destroy` leaves (decision 6): only that administrator entry.** After the slice's
  `destroy` (179 resources), with the read-only profile: no registered locations, no LF-Tags,
  no opt-ins, no grants besides `IAM_ALLOWED_PRINCIPALS`, no Glue databases; the defaults
  still `IAM_ALLOWED_PRINCIPALS: ALL`, `CROSS_ACCOUNT_VERSION` 4. The next `apply` rebuilt the
  Lake Formation resources with the rest.
- **Tags don't survive a rebuild; they are reapplied (decision 6).** dbt-athena's Iceberg
  `table` materialization builds a new Glue table and renames it into place, so the old table's
  column tags go with it: a rebuild with tagging switched off left the new table with no
  LF-Tags, so a tag-granted role matches none of its columns (fail-closed, never open). So
  dbt tags every column of each `lhs_gold_pii` model after each prod build (`lf_tags_config`, generated from the spec),
  not Terraform: Terraform can't name a table that dbt replaces. `lhs-dbt` needs the LF-Tag
  `ASSOCIATE` grant and the IAM actions `lakeformation:GetResourceLFTags`,
  `AddLFTagsToResource` and `RemoveLFTagsFromResource` for it.
- **Grants and opt-ins survive a rebuild:** they name the database and the table wildcard,
  not a table, and the proof passed after the lookups were rebuilt.
- **`lhs-dbt` still writes through IAM (decision 4),** but creating tables in the registered
  location also needs a `DATA_LOCATION_ACCESS` grant on it.
- **Key columns carry `pii=direct`:** a role granted by tag sees only tagged columns, so an
  untagged key would hide the row's identity from `lhs-pii-reader`.
- Provider details: opt-ins state `catalog_id` (otherwise a replacement every plan) and are
  created one after another (in parallel Lake Formation refused some with "Database
  lhs_gold_pii not found"); the database `DESCRIBE` grants ignore changes to `permissions`,
  because the provider reads `IAM_ALLOWED_PRINCIPALS`' `ALL` into them.

## Alternatives considered

- **No Lake Formation:** simplest, since ADR 0038 works without it, but leaves AWS's main
  governance service out of a governance phase.
- **Lake Formation account-wide, with credential vending for MotherDuck:** the full AWS answer
  and the prerequisite for OAuth through AWS Sign-In, but it re-grants every role of every
  phase, and the REST catalog would still grant whole tables only.

## Consequences

- Two permission systems run side by side in one account, which is what hybrid mode is for, and
  must be explained when shown.
- MotherDuck can't read `lhs_gold_pii`, by design.
- Production answer: Lake Formation account-wide with LF-Tags, or the target platform's own
  masking (Snowflake masking policies, Unity Catalog column masks).
