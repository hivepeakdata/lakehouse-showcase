# ADR 0009: A management account and a workload account, with people signing in through Identity Center

- Status: Accepted
- Date: 2026-11-11
- Revised: 2026-11-12, region changed from `us-east-1` to `us-west-2` (S3 design doc, D5)

## Context

The project moves to AWS, in a new AWS account owned by the LLC. That account will pay the bill
and will probably host later projects too. The lakehouse needs buckets, roles and later Spark,
Glue and Airflow, and it is torn down after demos (ADR 0012). Nobody else works in the account
today, but the set-up should be one a reviewer recognises as how AWS is meant to be run, and
the owner has to explain it.

Three questions: how many accounts, how people sign in, and what stops a mistake (a resource in
a forgotten region, a leaked credential) from becoming a large bill.

## Decision

1. **An AWS Organization with two accounts.** The LLC's account is the management account: it
   holds billing, the organization, IAM Identity Center, the Terraform state bucket, the budget
   and the organization's CloudTrail trail, and never runs project data or compute. A member
   account, `lakehouse-showcase`, holds everything the project builds. A later project gets its
   own member account.
2. **People sign in through IAM Identity Center**, never as IAM users. One user (the owner) with
   MFA required, in an `admins` group, with the `AdministratorAccess` and `ReadOnlyAccess`
   permission sets on both accounts. The CLI uses SSO profiles and short-lived credentials. No
   long-lived access keys exist.
3. **Root users are locked away.** MFA on each root user, no root access keys, a separate email
   per account. Root is used only for the few tasks that require it.
4. **Workloads use roles in the member account**, created by the project's Terraform:
   `lhs-simulator-writer` first (ADR 0011), later bronze, test and engine roles. Each role gets
   only the buckets and actions its job needs. Locally the owner assumes the same role the
   scheduler will use, so permissions are exercised before Airflow exists.
5. **Guardrails as service control policies on the member account:** deny every region except
   `us-west-2` (with AWS's documented exemptions for global services), deny the member account's
   root user, deny leaving the organization.
6. **One organization CloudTrail trail** for management events, stored in the management
   account.
7. **A short manual runbook, then Terraform.** Creating the management account, enabling
   Organizations and Identity Center, and creating the first admin user can't be done by
   Terraform, which needs credentials to run. They are written down as a runbook. Everything
   after that is Terraform, in a separate `terraform/org` root that is never destroyed, and the
   runbook's resources are adopted into it with `import` blocks.

## Alternatives considered

- **One account for everything.** Fewer moving parts, and it would work. But service control
  policies can't restrict the management account, so the region guardrail and the root
  denial would not be possible; the project's bill would be mixed with anything else the LLC
  runs; and there would be no clean way to remove everything at once. An organization costs
  nothing, so the second account is the cheap option.
- **IAM users with access keys.** The traditional way, still common in tutorials. Keys are
  long-lived, end up in dotfiles and leak; Identity Center gives temporary credentials and one
  place to turn access off.
- **A full landing zone (Control Tower, separate log-archive and security accounts).** The right
  shape for a company with teams, but it adds accounts, cost and set-up that a one-person
  portfolio project doesn't use. The two-account organization can grow into it.
- **Guardrails by IAM policy only.** An admin in the account can change their own IAM policies;
  a service control policy is set from outside the account and caps even the admin.

## Consequences

- The owner signs in once with `aws sso login` and switches accounts by CLI profile. Terraform
  runs as admin; uploads run as the writer role.
- Creating anything outside `us-west-2` in the member account fails. If a later phase needs a
  service available only elsewhere, the region list in `terraform/org` changes first.
- `terraform/org` owns long-lived things (accounts, permission sets, policies, trail, budget) and
  is never destroyed. Project resources live in `terraform/lakehouse` and can be destroyed freely.
- CloudTrail answers "who changed what" across both accounts, which phase 3's governance work can
  build on.
- Every engine that later reads the lakehouse (Snowflake, Databricks, MotherDuck) gets its own
  role in the member account rather than shared credentials.
