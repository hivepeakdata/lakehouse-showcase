# ADR 0049: No service account keys on GCP, enforced by org policy

- Status: Accepted, 2026-12-16 (phase 5 D2; slice 1's verify item changed it, and the owner
  chose the organization)
- Date: 2026-12-16

## Context

ADR 0009 rules out long-lived secrets on AWS: people use Identity Center, workloads use roles,
and nobody creates IAM users or access keys. Phase 5 needs the same on Google Cloud. A service
account key is a downloadable JSON file that works until someone deletes it, which makes it
GCP's equivalent of an access key.

D2 planned a guard: the org policy constraint `iam.disableServiceAccountKeyCreation`, set on the
project. Slice 1 checked whether that works on a project with no organization (phase 5 design,
"As built: slice 1"):

- Setting any org policy needs `orgpolicy.policy.set`, which comes with Organization Policy
  Administrator (`roles/orgpolicy.policyAdmin`). That role can be granted on an organization
  only. A project Owner can read policies but not set them.
- So **on a project with no organization, nobody can set the constraint.** No page says so in
  one sentence; it follows from those two facts.
- Organizations created on or after 2024-05-03 enforce this constraint by default. Google
  creates the organization when a Workspace or Cloud Identity domain makes its first project or
  billing account.

That turned the guard into a choice for the owner: an organization, or no guard beyond the claim
that nothing creates keys.

## Decision

1. **An organization, through Cloud Identity Free** on the owner's business domain, verified by a
   DNS TXT record. Cloud Identity handles sign-in only; the domain's mail is unchanged. The
   project is created under the organization.
2. **The guard is in the code.** `terraform/gcp` sets `iam.disableServiceAccountKeyCreation` on
   the project (`google_org_policy_policy`, `enforce_key_policy = true`), even though the new
   organization already enforces it by default. A default can be changed in the console; a
   resource in Terraform shows up in the next plan if it is changed. After the apply,
   `gcloud org-policies describe` shows it enforced, set on the project and effective.
3. **Organization Policy Administrator is granted to the owner on the organization,** with
   `gcloud organizations add-iam-policy-binding`. Organization Administrator, which the domain's
   super admin gets, can grant roles but can't set policies. A project's IAM page doesn't offer
   the role at all, because it is grantable only on the organization. The runbook records both.
4. **People sign in with Google, through `gcloud`.** `gcloud auth login` and
   `gcloud auth application-default login` give Terraform, `sim stream --sink pubsub` and
   `gcp refuse` the owner's own credentials: a refresh token in `~/.config/gcloud/`, not a key.
5. **Workloads run as identities with no keys:**
   - **The BigQuery subscription** writes as Pub/Sub's own service agent. The agent may write to
     `lhs_gcp.transactions_raw` and nothing else, publish to the dead-letter topic, and
     acknowledge on the subscription it dead-letters from.
   - **`gcp check` runs as `lhs-check`,** a service account with BigQuery Data Viewer on the
     dataset and Job User on the project. The owner reaches it by impersonation: Service
     Account Token Creator on that one account, and 15-minute tokens. `lhs-check` has no
     user-managed keys, and the policy means it can't get one.
   - **Snowflake (slice 2)** reads Cloud Storage through its own storage integration: a service
     account on Snowflake's side, and our grant on one bucket. That is the same pattern as
     `lhs-snowflake` on AWS (ADR 0047).

## Alternatives considered

- **No organization, no guard** (`enforce_key_policy = false`): what remains is that no identity
  but the owner exists and nothing in the repo creates keys. It's true, but nothing enforces it.
  That is weaker than ADR 0009, where an SCP enforces the region and nobody can create IAM users.
- **Google Workspace instead of Cloud Identity Free:** also gives an organization, but it is paid
  and moves the domain's mail. Nothing here needs Workspace's apps.
- **`gcp check` as the owner with read-only roles:** simpler, with no service account. But the
  owner is also the project's admin, so the check would run with every permission and nothing
  would show it only needs to read. Impersonating `lhs-check` makes the check's reach explicit,
  as `lhs-showcase-readonly` does for `bronze check`.

## Production answer

The same, with more of it: the organization's baseline constraints enforced at the organization
or folder, not on one project. Workload identity federation for anything outside Google (CI,
other clouds) in place of keys. Short-lived tokens through impersonation for people. If a key
is ever unavoidable, a documented exception with an expiry
(`iam.serviceAccountKeyExpiryHours`).

## Consequences

- The project depends on the organization: setting it up is the runbook's step 2, and
  rebuilding it means a verified domain.
- `terraform apply` needs the owner to hold Organization Policy Administrator on the
  organization; without it, the apply fails on the policy, partway through.
- The constraint blocks user-managed keys only. Google-managed keys, which Google rotates and
  never hands out, still back every service account, which is what makes impersonation work.
