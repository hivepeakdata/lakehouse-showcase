# S3 landing design

Status: all decisions made (owner, 2026-11-11; listed at the end); ready for slice 1; slices 1b, 2 and 3 built (see "As built")
Depends on: [simulator design](simulator-design.md) (complete), ADR 0007 (daily runs from saved
state), ADR 0008 (corruption at arrival)

## Purpose

Put the simulator's output in S3, provisioned by Terraform, so the next phase (PySpark bronze on
Iceberg) reads landing files from where a real pipeline would. This phase is the AWS foundation:
a new AWS organization for the LLC with sign-in and permissions, Terraform with remote state, the
buckets, one writer role, a cost alarm, and an upload step that keeps S3 an exact copy of what
the simulator wrote.

It does not build bronze, the Glue databases, Airflow or engine access (Snowflake, Databricks,
MotherDuck). Those phases add their own buckets, roles and catalog entries to the same Terraform.

## What exists today

The simulator writes three local trees (CLI defaults shown):

| Tree | Local path | Contents | Size at scale 0.1 |
|---|---|---|---|
| Landing | `output/landing/expense_product/<table>/dt=YYYY-MM-DD/part-NNNNN.parquet` | Corrupted daily batches, what bronze reads | 301 MB, ~9k files |
| Truth | `truth/expense_product/<table>/dt=.../part-....parquet` | Clean batches, same layout | 294 MB |
| State | `output/state/expense_product/<YYYY-MM-DD>/` | Last 7 daily snapshots for `sim day` | 1.8 MB |

Contracts the upload must keep:

- `backfill` wipes and rewrites everything. `day D` rewrites only the `dt=D` folder of each table
  and clears it first, so a rerun with fewer files leaves no stale `part-` files (slice 5).
- `day D` refuses to run unless the snapshot for D-1 exists, and the snapshot is written last: a
  run that crashes before it leaves the previous state untouched and can simply be rerun
  (ADR 0007).
- Output is deterministic: the same seed, scale and spec give byte-identical files. Everything in
  this phase can be regenerated from the seed.

## Proposed architecture

```
 laptop (later: Airflow)                         workload account, us-west-2
 ┌───────────────────────┐   aws s3 sync          ┌────────────────────────────────────┐
 │ sim backfill / day    │ ─── landing ─────────► │ lhs-<acct>-landing   (bronze reads) │
 │  output/landing       │ ─── truth ───────────► │ lhs-<acct>-truth     (tests only)   │
 │  truth/               │ ◄── state (pull) ───── │ lhs-<acct>-ops       state/         │
 │  output/state         │ ─── state (push) ────► │                                    │
 └───────────────────────┘   as role             └────────────────────────────────────┘
                             lhs-simulator-writer   (the tfstate bucket is in the management
                                                    account, see D8)
```

Object keys mirror the local trees below the zone folder, so
`output/landing/expense_product/transactions/dt=2026-11-01/part-00000.parquet` becomes
`s3://lhs-<acct>-landing/expense_product/transactions/dt=2026-11-01/part-00000.parquet`. The
bucket name already says `landing`, so the key drops it (the spec's `path_template` describes the
local tree).

The Iceberg warehouse bucket (`lhs-<acct>-lakehouse`) and the Glue databases arrive with the
bronze phase, in the same Terraform root.

## Decisions

Each was a recommendation the owner decided on; the significant ones are recorded as ADRs 0009-0012
(listed below).

### D1. Buckets: one per zone, or one bucket with prefixes

**Decided (owner, 2026-11-11): one per zone, named `lhs-<account id>-<zone>`.**

- **One per zone (recommended):** `landing`, `truth`, `ops`, and later `lakehouse`. Each bucket
  gets its own policy, lifecycle and versioning setting, and access is granted per bucket ("bronze
  can read landing and write lakehouse; nothing but tests can read truth") rather than per prefix
  inside one policy. The boundary between raw input and managed tables is visible in the bucket
  list, which is easy to explain.
- One bucket with `landing/`, `truth/`, `state/`, `warehouse/` prefixes: fewer resources, but
  prefix-scoped IAM conditions are easier to get wrong, and settings like versioning apply to the
  whole bucket.

Names: `lhs-<account id>-<zone>`. Bucket names are global, and the account id makes them unique
without random suffixes, so a destroy and re-apply gets the same names back.

### D2. Truth in S3

**Decided (owner, 2026-11-11): its own bucket, readable only by tests.**

Recommended: yes, in its own bucket, readable only by a test role (later: the dbt test run).
Silver can then be reconciled against truth: "after dedupe, late-arrival handling and cleaning,
silver equals truth's latest version of every row". That turns the deliberate mess into a
measurable result, which is a strong showcase point. Bronze, silver and gold jobs never get read
access to it, so the pipeline can't cheat.

Alternative: keep truth local and run reconciliation from a laptop. Simpler, but the check
can't run in Airflow or CI.

### D3. Uploading: replace each day's folder, snapshot last

**Decided (owner, 2026-11-11): as below.**

The upload has to give S3 the same guarantees the local trees have.

- **`day D`:** for each table, `aws s3 sync <local dt=D folder> <s3 dt=D prefix> --delete`. A
  plain `sync` never deletes, so a rerun that writes fewer files would leave a stale
  `part-00001.parquet` that bronze would read. Scoping `--delete` to one `dt=D` folder means only
  that day can lose objects.
- **`backfill`:** `aws s3 sync output/landing/expense_product s3://.../expense_product --delete`
  over the whole tree (and the same for truth), matching the local wipe.
- **Order:** landing, then truth, then the state push. Same rule as ADR 0007: if anything fails
  before the snapshot is uploaded, S3 still holds the D-1 state and the run is simply repeated.
  A rerun is deterministic, so it uploads the same bytes.
- **State:** before `day D`, pull `s3://.../ops/state/expense_product/` into `output/state`;
  after it, push back with `--delete` so pruning to 7 snapshots carries over. `backfill` pushes
  with `--delete` too, which also clears old snapshots after a spec change.
- **One run at a time.** Two concurrent runs would race on state. Until Airflow exists that's a
  rule; in Airflow the simulator DAG gets `max_active_runs=1`.
- **Readers wait for the upload.** While a `sync --delete` runs, a `dt=D` folder can briefly hold
  a mix of new and stale files. Bronze is only triggered after the upload task succeeds (same DAG,
  downstream task), so no completion marker file is needed. Revisit if anything outside the DAG
  starts reading landing.

### D4. Where the upload code lives

**Decided (owner, 2026-11-11): a shell script around the AWS CLI; the simulator stays
network-free.**

- **A shell script around the AWS CLI (recommended):** `scripts/sim_run.sh day 2026-11-02` pulls
  state, runs `sim day`, syncs landing and truth, pushes state. Airflow later calls the same
  script (BashOperator or a container), so the sequence is tested before Airflow exists. The
  simulator stays network-free, as the project rules require for its tests.
- A `sim upload` command using boto3: more code to write and test for what `aws s3 sync` already
  does, and it would bring AWS credentials into the simulator package.

### D5. Region

**Decided (owner, 2026-11-12): `us-west-2` (Oregon).** Changed from `us-east-1` (decided
2026-11-11) before anything regional existed, so the change cost only these docs.

- The engines that read the lakehouse must sit in the same region, or every query pays
  cross-region transfer and latency. Snowflake, Databricks and MotherDuck all offer `us-west-2`
  (MotherDuck lists it as a Tier 1 region, same as `us-east-1`; checked 2026-11-12).
- Prices for the services this project uses are the same in both regions.
- `us-east-1` is AWS's oldest and busiest region and has had the most large outages; `us-west-2`
  is one of AWS's main regions, with new services arriving early.
- It is closer to the owner (Utah), which only matters for the console.
- Global services (IAM, Organizations, Billing, Budgets) run from `us-east-1` behind the scenes
  whatever region is chosen; the region SCP exempts them.

All buckets and later compute stay in `us-west-2`.

### D6. Disposable infrastructure

The plan says "deploy for demos, then tear down". Because every byte in landing, truth and state
can be regenerated from the seed, the data buckets are disposable:

- `force_destroy = true` on landing, truth, ops (and later lakehouse), so `terraform destroy`
  removes them with their contents.
- Rebuilding is `terraform apply`, then a scale 0.1 backfill and upload (minutes, cents).
- The only thing not regenerable is Terraform's own state, so the `tfstate` bucket lives in a
  separate bootstrap root that is never destroyed, with `force_destroy = false`.

This is a design choice worth its own ADR (0012): determinism in the simulator is what makes cheap
teardown safe.

### D7. Bucket settings

**Decided (owner, 2026-11-11): as below.**

| Setting | Landing | Truth | Ops | tfstate |
|---|---|---|---|---|
| Block public access | on | on | on | on |
| Encryption | SSE-S3 | SSE-S3 | SSE-S3 | SSE-S3 |
| Versioning | off | off | off | **on** |
| `force_destroy` | true | true | true | false |
| Bucket owner enforced (ACLs off) | yes | yes | yes | yes |

- **Versioning off on the data buckets.** Their contents
  are regenerable, so versions add no recovery value; with reruns and `--delete` they would only
  pile up noncurrent copies. The lakehouse bucket will also run without versioning: Iceberg keeps
  its own snapshots, and expiring them must actually free storage.
- **Versioning on for tfstate:** it is the one thing that can't be regenerated, and a bad apply
  can be rolled back from an older version.
- **SSE-S3, not KMS:** KMS adds per-request cost and key policy work for no gain on synthetic
  data. Revisit for the phase 3 governance work if a customer-managed key is part of the story.
- Block public access and SSE-S3 are already defaults for new buckets; Terraform states them
  explicitly so the intent is reviewable.

### D8. AWS accounts, sign-in and IAM

**Decided (owner, 2026-11-11): a new AWS account for the LLC hosts the project, and its IAM set-up
is part of this phase. Two accounts in an AWS Organization: management and `lakehouse-showcase`.**
The rest, including the SCPs and the CloudTrail trail in slice 1, was decided as proposed.

**Two accounts in an AWS Organization.** AWS's own guidance is to keep workloads
out of the account that pays the bill, and an organization costs nothing.

| Account | Holds | Never holds |
|---|---|---|
| Management (the LLC's new account) | Billing, the organization, IAM Identity Center, the Terraform state bucket, the budget, the organization's CloudTrail trail | Project data or compute |
| `lakehouse-showcase` (member) | Everything the project builds: buckets, roles, later Glue, Spark, Airflow | Terraform state |

Why two: the management account can't be restricted by organization policies, so anything run
there is unguarded. With the project in its own account, organization policies (SCPs) can fence
it in, its bill is separate, and in the worst case the whole account can be closed. A later
project gets its own member account the same way. One account is simpler, and still works, but
gives up all three.

**Root users.** Each account has a root user (the email it was created with) that can do
anything. Use it only for the handful of tasks that need it: MFA on it (a passkey or
authenticator app), no access keys, and a unique email per account (plus-addressing on the
LLC's address works, e.g. `aws+showcase@`).

**People sign in through IAM Identity Center**, not IAM users:

- One Identity Center user (you) with MFA required, in an `admins` group.
- Permission sets (an Identity Center permission set becomes a role in each account it's assigned
  to): `AdministratorAccess` for Terraform and the console, `ReadOnlyAccess` for looking around
  without the risk of changing anything.
- `aws configure sso` creates CLI profiles such as `lhs-mgmt-admin`, `lhs-showcase-admin` and
  `lhs-showcase-readonly`. One `aws sso login` gives short-lived credentials for all of them.
  No long-lived access keys exist anywhere.

**Workload roles live in the member account and are Terraformed with the project:**

- `lhs-simulator-writer`: list, get, put and delete on the landing and truth buckets and on
  `ops/state/`. Nothing else. Its trust policy lets the account's Identity Center roles assume it,
  and later Airflow's role. Locally a `lhs-simulator` CLI profile assumes it on top of the SSO
  login, so every upload runs with exactly the permissions Airflow will have.
- Later phases add a bronze role (read landing, write lakehouse), a test role (read truth and
  lakehouse), and roles for Snowflake, Databricks and MotherDuck.

**Guardrails (SCPs on the member account):**

- Deny every region except `us-west-2`, with AWS's documented exemptions for global services
  (IAM, Organizations, STS, Budgets and similar). A resource forgotten in another region is a
  classic surprise bill; this makes it impossible.
- Deny the member account's root user, and deny leaving the organization.

**Audit:** one organization CloudTrail trail for management events, into a bucket in the
management account. The first copy of management events is free; only the S3 storage costs
anything. It answers "who changed what", and it is a cheap governance signal for phase 3.

**What is clicked, and what is Terraform.** A few steps can't be Terraform because Terraform
needs credentials to run at all. They are a one-time runbook (`docs/runbooks/aws-account-setup.md`,
written in slice 1a):

1. Create the management account; MFA on root; enable IAM access to billing.
2. Enable AWS Organizations and IAM Identity Center (in `us-west-2`).
3. Create your Identity Center user, the `admins` group and the `AdministratorAccess` permission
   set, and assign it on the management account, so you can sign in without root.

Everything after that is Terraform, including adopting the step 3 resources with `import` blocks
so Terraform manages them from then on.

## Terraform layout

```
terraform/
  bootstrap/   management account. Creates the tfstate bucket, then moves its own state into it.
  org/         management account. Member account, SCPs, Identity Center groups, permission sets
               and assignments, CloudTrail, budget. Rarely changed, never destroyed.
  lakehouse/   member account. Buckets and workload roles (later Glue, Spark, ...). Destroyed
               after demos.
    main.tf  s3.tf  iam.tf  variables.tf  outputs.tf  example.tfvars
```

- One state bucket in the management account holds every root's state under its own key
  (`org/terraform.tfstate`, `lakehouse/terraform.tfstate`). The `lakehouse` root's backend uses
  the management profile and its AWS provider uses the member account's profile, so destroying
  the project can never touch its own state.
- Split into roots by how often things change and who may destroy them: `org` almost never
  changes and must never be destroyed by accident; `lakehouse` is destroyed after every demo.

- Terraform `>= 1.17` (1.17.2 installed), so the S3 backend locks with a lock file
  (`use_lockfile = true`) instead of a DynamoDB table.
- `lifecycle { prevent_destroy = true }` on the state bucket and the member account, so a
  mistaken `destroy` stops at plan time instead of trying to remove them.
- AWS provider pinned to a minor version; `default_tags` on every resource
  (`project = lakehouse-showcase`, `managed_by = terraform`) so cost explorer can filter on them.
- No modules yet: four buckets with slightly different settings are clearer as plain resources
  with a `locals` map. Extract a module when a later phase repeats the pattern.
- `example.tfvars` is committed (the `.gitignore` already allows it); real `*.tfvars` are not.
  The budget alert email is a variable, never hardcoded.

### How Terraform state works

Terraform's state is a JSON file that records, for every resource in the code, which real AWS
object it manages and what that object looked like the last time Terraform saw it. The code
says what should exist (`aws_s3_bucket.landing`); the state says "that is the bucket
`lhs-123456789012-landing`, created by me, with these settings".

Every `terraform plan` compares three things:

1. **The code:** what you want.
2. **The state:** what Terraform believes it manages.
3. **AWS itself:** before planning, Terraform refreshes the state by asking AWS about each
   resource in it.

The plan is the difference. So state does track what exists *because of the code*, with limits
worth knowing:

- **It only knows what it created or imported.** A bucket made by hand in the console is
  invisible to Terraform: no plan shows it and `destroy` won't remove it.
- **Changes made by hand show up as drift.** Turn versioning on in the console and the next plan
  offers to turn it back off. Delete a managed bucket by hand and the next plan offers to create
  it again.
- **`apply` writes the state; `destroy` empties it.** After a successful destroy the state lists
  nothing, because everything it listed was deleted. An empty plan means code, state and AWS all
  agree.

Why it gets its own bucket, with versioning, locking and no hand edits:

- **Losing it is the real disaster.** Terraform forgets everything it manages. The next apply
  tries to create the buckets again and fails on the names, while the old ones keep running and
  billing, unknown to Terraform. The fix is importing each resource back by hand. Versioning on
  the state bucket means a lost or corrupted state is one restore away.
- **Two applies at once would corrupt it.** The lock file (`use_lockfile`) makes the second
  apply wait or fail.
- **It can hold secrets.** Some resources store generated passwords or keys in state in plain
  text, so the bucket is private and encrypted, and state is never committed (`*.tfstate` is
  already in `.gitignore`).
- **Change it only through Terraform:** `import` blocks adopt existing resources, `moved` blocks
  record renames, `terraform state rm` forgets a resource without deleting it. `terraform state
  list` and `terraform plan -refresh-only` are the safe ways to look.

## Cost

At scale 1 (about 3 GB per tree) storage is well under $1 a month at S3 Standard prices
(about $0.023 per GB-month in `us-west-2`). A scale 0.1 backfill is about 18k PUTs for landing
and truth (about $0.005 per 1,000), so well under a cent; daily runs add a few dozen. The bill
in later phases is compute (Spark, warehouses, Kafka), not this storage.

A monthly cost budget with an email alert (decided: $25, with alerts at 50% and 100% of actual
spend and 100% of forecast) goes in from the first apply, so a forgotten cluster in a later phase
is caught. It lives in the management account, which sees the bill for the whole organization.

## Build slices

Same rules as the simulator: one slice at a time; the next starts when "done when" passes. The
"owner" row is done by the owner, not an agent: it creates an account, sets up MFA and needs a
payment card. 1b can't start until it is done.

| Slice | Scope | Done when |
|---|---|---|
| 1a | `docs/runbooks/aws-account-setup.md`: the manual steps, written so the owner can follow them click by click, plus `aws configure sso` for `lhs-mgmt-admin`; a second short section, used after 1b, adds the member account profiles (`lhs-showcase-admin`, `lhs-showcase-readonly`, `lhs-simulator`) | The owner has reviewed it; each step says what to click, what to record (account ids, Identity Center instance ARN and identity store id, the user and group ids) and how to check it worked |
| owner | Follow the runbook: create the management account, root MFA, enable Organizations and Identity Center, create the user, group and admin permission set, `aws sso login` | `aws sts get-caller-identity --profile lhs-mgmt-admin` shows the Identity Center admin role, not root; the recorded ids are in the owner's `terraform.tfvars` |
| 1b | Variable names must match the owner's existing, gitignored `terraform/bootstrap/terraform.tfvars` and `terraform/org/terraform.tfvars` (commit matching `example.tfvars` with placeholders; never read real values into chat). `terraform/bootstrap` (state bucket, then its state migrated into it) and `terraform/org` (member account, `import` blocks for the runbook's resources, AWS's default SCP (deny leaving the organization and closing accounts, attached to the root by the console) and its attachment, read-only permission set, assignments, SCPs, CloudTrail, budget) | After the runbook's second section, you sign in with SSO to both accounts as admin and read-only, root is used for nothing; a read call outside `us-west-2` from the member account is denied by the region SCP (`aws ec2 describe-vpcs --region us-east-1 --profile lhs-showcase-readonly` fails with an explicit deny; the same call in `us-west-2` works). A read is used so a failed guardrail can't create anything; `terraform plan` is empty for both roots right after apply, including the imported resources; the budget shows in the management account |
| 2 | `terraform/lakehouse`: buckets and `lhs-simulator-writer` | `plan` is empty right after apply; an anonymous `GET` on each bucket is denied; the writer role can put to landing and can't read truth's policy or anything outside its buckets; `destroy` then `apply` gives the same bucket names |
| 3 | `scripts/sim_run.sh` (`backfill` and `day`): state pull, run, landing and truth sync, state push | After a scale 0.1 backfill, the S3 listing equals the local tree (keys and sizes); a planted stale `part-00009.parquet` in an S3 `dt=D+1` folder is gone after rerunning `day D+1`; `day D+1` run from state pulled from S3 gives the same files as a local `day D+1`; killing the script before the state push and rerunning gives the same result |
| 4 | Teardown drill and docs | `terraform destroy` on `lakehouse`, `apply`, backfill and upload reproduce the same keys and sizes (determinism end to end); the README explains how to bring the stack up and down |

## As built: slice 1b (2026-11-12)

What was applied, and where it differs from the design above.

- **`terraform/bootstrap`:** state bucket `lhs-<management id>-tfstate` (versioned, SSE-S3, public
  access blocked, `prevent_destroy`, TLS-only policy, noncurrent versions expire after 90 days).
  First applied on local state, then migrated into itself. Backend settings are partial: the
  bucket name has the account id in it, so each root reads it from a gitignored `backend.hcl`
  (`example.backend.hcl` is committed).
- **`terraform/org`:** adopts the organization, AWS's default SCP and its root attachment, the
  `admins` group, the AdministratorAccess permission set (and its policy attachment) and its
  management-account assignment with `import` blocks. Creates the `lakehouse-showcase` member
  account (`prevent_destroy`), two SCPs on it (deny outside `us-west-2` with the documented
  global-service exemptions; deny root user), the ReadOnlyAccess permission set, assignments of
  both permission sets to `admins` on both accounts, an organization CloudTrail trail (multi-region
  so IAM events are recorded; logs expire after 365 days) and the $25 `lhs-monthly-cost` budget.
- **The default SCP covers "deny leaving the organization"**, so there is no second copy.
- **Differences from the plan:**
  - The Identity Center *user* is not a Terraform resource. Managing it would put the owner's
    name and email into code or state, and access comes from the group. `user_id` stays a
    declared variable and is unused.
  - No budget was made by hand (the runbook's step 7b was removed), so Terraform creates it and
    `existing_budget_name` is gone.
  - The CloudTrail bucket expires logs after a year; the design did not say.
- **Done-when, checked 2026-11-12:** `plan` is empty for both roots right after apply; the
  `lhs-showcase-admin` and `lhs-showcase-readonly` profiles sign in as the owner's Identity Center
  user (assumed `AWSReservedSSO_*` roles, not root); `ec2 describe-vpcs` with the read-only
  profile works in `us-west-2` and fails in `us-east-1` with an explicit deny from
  `lhs-deny-other-regions` (a read call, so a broken guardrail couldn't create anything). Both
  permission sets are provisioned to both accounts. The organization trail is logging and the
  budget shows in the management account.

## As built: slice 2 (2026-11-12)

`terraform/lakehouse` (member account; state in the bootstrap bucket under its own key).

- **Buckets:** `lhs-<showcase account id>-landing`, `-truth` and `-ops`, from one `local.zones`
  map with `for_each`. Each has ACLs disabled (`BucketOwnerEnforced`), all four public-access
  blocks, SSE-S3, no versioning, `force_destroy = true`, a lifecycle rule that aborts incomplete
  multipart uploads after 7 days, and a bucket policy denying non-TLS requests.
- **`lhs-simulator-writer`:** trusted only for the account's `AWSReservedSSO_AdministratorAccess_*`
  roles (matched by pattern, since SSO role names carry a generated suffix). It can list, get, put
  and delete objects in landing and truth, and in `ops` only under `state/`. It has no bucket-level
  actions and nothing outside these three buckets.
- **Difference from the plan:** the bucket tags first used semicolons in their values, which S3
  rejects (tag values allow only letters, digits, spaces and `+ - = . _ : / @`). The values were
  reworded, and `s3.tf` has a comment saying why.
- **Done-when:** checked by the owner on 2026-11-12, including the `destroy` then `apply` drill.

## As built: slice 3 (2026-11-12)

`scripts/sim_run.sh backfill [sim options]` and `scripts/sim_run.sh day YYYY-MM-DD`; checked with
`shellcheck`.

- **Account id:** bucket names are built from `aws sts get-caller-identity`, so nothing
  account-specific is in git. The profile defaults to `lhs-simulator`; `SIM_OUT` and `SIM_TRUTH`
  move the local trees (the checks below ran in a scratch directory).
- **`day D` pulls state into an empty local folder**, not over the old one: `aws s3 sync` compares
  size and modified time, not content, so merging into stale local files could keep a wrong copy.
- **A table with no `dt=D` folder after the rerun has its S3 `dt=D` prefix emptied** with
  `aws s3 rm --recursive`. `sync --delete` needs a source folder, and the simulator clears a local
  `dt=D` folder on rerun, so without this a rerun that wrote nothing for a table would leave the
  old files in S3.
- **Done-when, checked 2026-11-12:**
  - A scale 0.1 backfill to 2026-11-01 (about 5.7 minutes) left landing (9,354 files), truth (9,326)
    and state (26) in S3 matching the local trees in keys and sizes.
  - A planted `part-00009.parquet` in `transactions/dt=2026-11-02` was gone after `day 2026-11-02`.
  - `day` run from state pulled from S3 gave the same landing and truth files (SHA-1 over the day's
    files) as a local `sim day` on the same state, for 2026-11-02 and 2026-11-03.
  - With the state push made to fail (a stub `aws` on `PATH`), S3 kept the 2026-11-02 snapshot as
    the newest; the rerun then gave the same files as the local run and added the 2026-11-03
    snapshot.
- S3 now holds this scale 0.1 data (regenerable, ADR 0012).

## As built: slice 4 (2026-11-12)

The teardown drill, plus a README section on bringing the stack up and down.

- **Drill:** recorded every key and size in landing, truth and ops; `terraform destroy` on
  `lakehouse` (20 resources; all three buckets then returned 404); `terraform apply` of a saved
  plan (20 added; a fresh `plan` was empty); then `sim_run.sh backfill --scale 0.1 --as-of
  2026-11-01`, `day 2026-11-02` and `day 2026-11-03`, the same runs that had filled the buckets
  (about 6 minutes in all).
- **Done-when, checked 2026-11-12:** the listings after the rebuild are identical to the ones
  before the destroy, keys and sizes: landing 9,368 objects, truth 9,340, ops 78 (three state
  snapshots of 26 files). Bucket names came back the same, since they are built from the account
  id.
- **Gotcha:** the first upload after the rebuild failed at `sts get-caller-identity` with
  `InvalidClientTokenId`. The CLI had cached a session for the old `lhs-simulator-writer`, and a
  role recreated under the same name has a new unique id, so the old sessions stop working.
  Deleting that role's file in `~/.aws/cli/cache` fixed it; the README says so.

## As built: fix for running in ECS (2026-11-16, airflow slice 2)

`scripts/sim_run.sh` defaulted `AWS_PROFILE` to `lhs-simulator` unconditionally, which breaks in
an ECS task: the profile doesn't exist there, so the CLI fails instead of using the task
role's credentials. The default now applies only when the caller supplies no credentials of its
own: none of `AWS_PROFILE`, `AWS_ACCESS_KEY_ID`, `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`,
`AWS_CONTAINER_CREDENTIALS_FULL_URI` or `AWS_WEB_IDENTITY_TOKEN_FILE` is set ("credentials come
from the caller", silver-gold D9; airflow design D3). Checked: `day 2026-11-03` ran in the
`lhs-sim` ECS task as `lhs-simulator-writer`, and `day 2026-11-04` from the laptop with no
`AWS_PROFILE` set still used `lhs-simulator` ([airflow design](airflow-design.md), as built:
slice 2).

## ADRs

- [0009](adr/0009-management-and-workload-accounts-with-identity-center.md): A management account
  and a workload account, people through Identity Center (D8).
- [0010](adr/0010-one-bucket-per-zone-with-truth-apart.md): One bucket per zone, with truth kept
  apart from the pipeline (D1, D2).
- [0011](adr/0011-upload-replaces-each-days-folder-and-pushes-state-last.md): The upload replaces
  each day's folder and pushes state last (D3, D4).
- [0012](adr/0012-disposable-infrastructure-because-data-is-regenerable.md): Disposable
  infrastructure, because the data is regenerable (D6, D7).

## Out of scope for this phase

- The lakehouse bucket, Glue databases and bronze (next phase).
- Airflow; the script is written so Airflow can call it.
- Engine access roles for Snowflake, Databricks and MotherDuck.
- Running the simulator in AWS (ECS or MWAA); it runs locally for now.
- S3 event notifications and streaming ingestion (phase 2).
- S3 Tables (managed Iceberg) instead of a general-purpose bucket with the Glue catalog: worth
  a look in the bronze phase, but the plan's Glue catalog has the widest engine support today.

## Decisions for the owner

All decided on 2026-11-11:

- D1: one bucket per zone, named `lhs-<account id>-<zone>`.
- D2: truth in its own bucket, readable only by tests.
- D3, D4: a shell script around `aws s3 sync` replaces each day's folder and pushes state last;
  the simulator stays network-free.
- D5: `us-west-2` (changed from `us-east-1` on 2026-11-12, before anything regional existed).
- D6: data buckets are disposable (`force_destroy`); the tfstate bucket is not.
- D7: versioning off on the data buckets, on for tfstate; SSE-S3.
- D8: a new AWS organization for the LLC with a management account and a `lakehouse-showcase`
  account; Identity Center for people; SCPs (region restriction, deny member root, deny leaving
  the organization) and an organization CloudTrail trail in slice 1.
- Budget: $25 a month, alerts at 50% and 100% of actual and 100% of forecast.
