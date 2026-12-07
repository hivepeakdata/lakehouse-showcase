# ADR 0039: Lake Formation runs in hybrid mode, for the restricted database only

- Status: Accepted by the owner, 2026-12-07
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
