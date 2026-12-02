# ADR 0027: MotherDuck holds only short-lived session credentials

- Status: Accepted by the owner, 2026-11-30 (applies ADR 0009 to MotherDuck; no exception)
- Date: 2026-11-30

## Context

ADR 0026 has MotherDuck's hosted compute read silver and gold through the Glue Iceberg REST
catalog as the read-only role `lhs-motherduck`. ADR 0009 forbids IAM users and access keys:
people sign in through Identity Center, workloads use roles.

Snowflake and Databricks assume a customer's role from their own AWS principal, with an external
ID. MotherDuck doesn't (its docs, read 2026-11-30, [MotherDuck design](../motherduck-design.md)
D2):

- A secret stored in MotherDuck (`CREATE SECRET ... IN MOTHERDUCK`) holds either static keys or
  temporary credentials. With `PROVIDER credential_chain` the chain is **resolved on the client**
  and MotherDuck stores the resulting key, secret and session token, which "usually expire with
  your AWS SSO or STS session".
- No page documents a MotherDuck AWS principal, a MotherDuck-managed role or an external ID.
  Role assumption is a profile in the client's `~/.aws/config`.
- AWS's keyless path for third-party engines, OAuth to the Glue Iceberg REST catalog through AWS
  Sign-In, needs the engine to act as an integration partner and needs Lake Formation grants;
  MotherDuck doesn't offer it.
- A role assumed from an SSO session is role chaining, capped at one hour.

## Decision

1. **No IAM user and no access key for MotherDuck.** ADR 0009 applies unchanged.
2. **MotherDuck's S3 secret holds session credentials of `lhs-motherduck`,** minted on the
   owner's laptop: the SSO admin session assumes the role through the `lhs-motherduck` CLI
   profile, and
   `CREATE OR REPLACE SECRET lhs_s3 IN MOTHERDUCK (TYPE s3, PROVIDER credential_chain, CHAIN 'config', PROFILE 'lhs-motherduck', REGION 'us-west-2')`
   stores them. They expire within an hour.
3. **The hourly refresh is the accepted cost.** A demo starts with the refresh; a query after
   expiry fails until the next one. The command lives in `motherduck/README.md`.
4. **`lhs-motherduck` is trusted by the Identity Center admin role,** like `lhs-dbt` and
   `lhs-reconcile`, and lives in `terraform/lakehouse`, so it goes with `destroy` (ADR 0012).
5. **Plain DuckDB on the laptop uses the same profile without storing anything:** the AWS SDK
   refreshes the assumed role itself.
6. **MotherDuck tokens are the owner's,** created in MotherDuck's UI and kept in the macOS
   Keychain or a gitignored file, never in git. A token is a MotherDuck credential, not an AWS
   one; a scheduled check (a later, optional slice) would put a service account's token in SSM
   Parameter Store, set by the owner outside Terraform so it is never in state.

## Alternatives considered

- **An IAM user's access key in MotherDuck:** never expires, so scheduled queries work, but a
  long-lived key held by a third party breaks ADR 0009 and the showcase's claim that no access
  key exists. Would need an ADR 0009 exception.
- **An Identity Center permission set for MotherDuck,** for sessions of up to 12 hours: keyless,
  but a person's sign-in held by a SaaS, defined in `terraform/org` and naming disposable
  resources from outside their root.
- **Session credentials refreshed by an ECS task** under `lhs-motherduck`: keyless on the AWS
  side and unattended, but needs a MotherDuck token in AWS and another task; deferred until a
  scheduled cross-engine check is wanted.
- **Waiting for OAuth through AWS Sign-In:** AWS's intended answer, not yet offered by MotherDuck,
  and it needs Lake Formation; revisited in phase 3.

## Consequences

- No long-lived AWS credential exists anywhere; what MotherDuck holds is read-only on synthetic
  silver and gold and expires within an hour.
- MotherDuck can't query the lakehouse unattended; scheduled checks need the ECS variant or a
  change of decision.
- **Not for BI tools.** A dashboard (Tableau or any other tool connected to MotherDuck) would
  fail with "security token expired" within an hour of the last refresh. The ECS refresh would
  keep it alive, but since slice 1 (2026-12-02) `md secret` drops and recreates the `lhs`
  database: a replaced secret didn't always reach an existing database. Each refresh would then
  leave a gap of about a second with no `lhs`, plus whatever the drop removes (MotherDuck
  shares, database-level grants, possibly Read Scaling replicas' view of the catalog; untested).
  If BI comes into scope, copy gold into MotherDuck's own storage after each `done/<D>` marker
  (the design's D1 D), or point the tool at Athena. Keep the Iceberg attach for showing that
  MotherDuck can read the lakehouse directly. Before that, recreate the database only when a
  query fails with the 403, and ask MotherDuck whether the stale-credential behaviour is a known
  bug.
- Revocation is IAM's "revoke active sessions" on `lhs-motherduck`, or `destroy`.
- After a rebuild, the role comes back with the same ARN; one secret refresh makes MotherDuck's
  `lhs` database work again, with no other MotherDuck change.
