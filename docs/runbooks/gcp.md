# Runbook: GCP project set-up (phase 5)

Why this exists: Terraform needs a project, a billing link and credentials before it can run,
so those steps can't be Terraform (phase 5 design D1, D2). The owner does every step here once,
before `terraform/gcp` is first applied. Everything after that is code.

Checked against Google's documentation on 2026-12-16 (phase 5 design, "As built: slice 1").
Google changes its console often. If a screen doesn't match, trust the screen, note the
difference here, and carry on with the same intent.

Rules while following this:

- **No service account keys, ever** (ADR 0009's rule, phase 5 D2). If a page offers to "create
  key" or "download JSON key", skip it. People sign in with `gcloud`, and workloads run as
  service accounts with no keys.
- Regional resources go in **`us-west1` (Oregon)**. A project has no region of its own:
  `terraform/gcp` puts each resource there.
- Record values straight into `terraform/gcp/terraform.tfvars` (gitignored, copied from
  `example.tfvars`). Never put them in git, chat or shared screenshots.
- Billing and payment details are the owner's alone, in Google's own pages.

Values you will record:

| Name | Step | Used for |
|---|---|---|
| `project_id` | 3 | `terraform/gcp`, `gcloud config`, `gcp check` |
| `billing_account_id` | 4 | `terraform/gcp` (the budget) |
| `owner_member` | 2 | `terraform/gcp` (`user:<your sign-in email>`) |
| `enforce_key_policy` | 2 | `terraform/gcp` (true only with an organization) |

---

## 1. Install the Google Cloud CLI

```bash
brew install --cask gcloud-cli
```

(Older Homebrew calls the cask `google-cloud-sdk`.) Then open a new shell and check it:

```bash
gcloud --version
```

## 2. Sign in, and find out whether you have an organization

The owner chose to have one (D2, decided 2026-12-16): the business domain is a **Cloud Identity
Free** account, so the project sits under an organization and the guard against keys is set.
How that was done, for a rebuild:

- Sign up for Cloud Identity Free with the business email (Google's Cloud Identity sign-up
  page), before any Google Account exists on that address: an existing one becomes a
  "conflicting account" to rename or transfer.
- Verify the domain with the TXT record Google shows. With Cloudflare DNS, Google offers to add
  it through Cloudflare. On 2026-12-16 that ended on an "Unauthorized Error 401" page, yet the
  record had been created and the domain verified. If it hasn't, add it by hand: DNS > Records
  > Add record, type `TXT`, name `@`, the `google-site-verification=...` value.
- Don't change the MX records, and skip any offer to set up Gmail: that is for Workspace mail.
  Cloud Identity only needs the TXT record.

Then sign in with that business email:

```bash
gcloud auth login
gcloud organizations list
```

`gcloud auth login` opens Google's own sign-in, with its own MFA. Google creates the
organization when the domain's first project or billing account is created, so a fresh Cloud
Identity account may list nothing until after step 3 or 4: check again before step 7. Then:

- **An organization is listed** (your Workspace or Cloud Identity domain): create the project
  under it in step 3, and set `enforce_key_policy = true`. Setting the policy needs the
  Organization Policy Administrator role (`roles/orgpolicy.policyAdmin`) **on the organization**.
  A project Owner can't set org policies. If `gcloud organizations get-iam-policy <org id>`
  doesn't show you with that role, grant it to yourself as the organization's admin. A
  project's IAM page doesn't offer this role (it is granted only on an organization), so use
  `gcloud organizations add-iam-policy-binding <org id> --member=user:<email>
  --role=roles/orgpolicy.policyAdmin`.
- **Nothing is listed** (a personal Google account): the project will have no organization, and
  nobody can set an org policy on it (phase 5 design, "As built: slice 1", D2). Set
  `enforce_key_policy = false`, and know that the guard against keys is then only that no
  identity but yours exists. This is the owner's call, recorded in ADR 0049.

Record `owner_member = "user:<the email you signed in with>"`.

## 3. Create the project

In the console: project picker, **New project**.

- Name: `lakehouse-showcase`. The project ID is permanent and globally unique: accept the
  suggested one or pick `lhs-showcase-<something>`, and record it as `project_id`.
- Location: your organization if step 2 listed one, otherwise "No organization".

## 4. Link billing

Console, **Billing**, then **Link a billing account** for the new project. Create the billing
account here if you have none: payment details are entered in Google's pages, by you. Record the
billing account id (`XXXXXX-XXXXXX-XXXXXX`, under Billing > Account management) as
`billing_account_id`.

A new billing account can stay closed until Google's first prepayment goes through (the Billing
page's banner says so). Check before step 7; this must print `True`:

```bash
gcloud billing projects describe <project_id> --format='value(billingEnabled)'
```

The account that created the billing account is its Billing Account Administrator, which is
what Terraform needs to create the $10 budget (D8). If step 8's apply fails on the budget with
a permission error, set `create_budget = false`, apply again, and create the budget by hand:
Billing > Budgets & alerts > Create budget, scope this project, amount $10 a month, alerts at
50%, 90% and 100% of actual spend, emailed to billing admins.

## 5. Credentials for Terraform and the scripts

```bash
gcloud config set project <project_id>
gcloud auth application-default login
gcloud auth application-default set-quota-project <project_id>
```

Application-default credentials are a refresh token for your own Google identity, stored in
`~/.config/gcloud/`. They are what Terraform, `sim stream --sink pubsub` and `gcp check` use. They
are not a service account key, and nothing here creates one.

## 6. Turn on the APIs Terraform needs to turn on the rest

```bash
gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
    billingbudgets.googleapis.com --project <project_id>
```

`terraform/gcp` enables everything else (`google_project_service`). These three it can't enable
for itself: enabling an API goes through Service Usage, reading the project goes through
Resource Manager, and budgets are called with this project as the quota project.

## 7. Terraform settings

```bash
cd terraform/gcp
cp example.tfvars terraform.tfvars                # then fill in steps 2-4's values
cp example.backend.hcl backend.hcl                # the state bucket's name, as in terraform/lakehouse
aws sso login --sso-session lhs                   # the state lives in the AWS state bucket
terraform init -backend-config=backend.hcl
terraform plan
```

## 8. First apply

Only with the plan summary shown and the owner's OK (CLAUDE.md). Then check the guard, if step 2
set it:

```bash
gcloud org-policies describe iam.disableServiceAccountKeyCreation --project <project_id>
```

## 9. Snowflake's side (phase 5 slice 2)

`snowflake/README.md`, "Phase 5": `sf setup gcp-trust`, then `snowflake_gcs` in
`terraform.tfvars`, plan and apply (with the OK), then `sf setup gcp`.

The organization enforces domain restricted sharing by default (organizations created on or
after 2024-05-03), so a grant to anyone outside it is refused with "do not belong to a permitted
customer". `terraform/gcp` replaces it on this project with the managed constraint allowing the
organization plus Snowflake's two service accounts (ADR 0050). Org policy changes take a few
minutes to apply: if the grants fail right after the policies are created, wait five minutes and
plan and apply again (the remaining grants only).

## 10. Recovering a file the pipe refused

`gcp check` names it (`refused file <name> (...; days: ...)`), with Snowflake's first error.
Snowpipe skipped the whole file (`ON_ERROR = SKIP_FILE`) and will never try it again on its own:
`ALTER PIPE ... REFRESH` skips files it already failed. So:

1. **Fix the cause, and decide whether a reload can work.** A reload is for a good file that
   met a wrong table or pipe (a lost grant, a column dropped by mistake, a transformation bug):
   fix that, then reload. If the file's values are wrong (a producer bug), the same reload fails
   the same way: fix the producer, and the day stays failed until it is investigated; don't
   replay the whole day again, which BigQuery's side would count as a second replay. A value the
   table can't hold by design (wider than the contract) is a contract change (ADR 0036), not a
   reload.
2. **Check nothing of the file is in the table.** With `SKIP_FILE` a refused file loads no rows,
   but confirm: `SELECT count(*) FROM LHS_GCP.RAW.TRANSACTIONS WHERE _file LIKE '%<name>'`
   must be 0. Otherwise delete those rows first, or the reload duplicates them.
3. **Reload it with the pipe's own statement:**

   ```bash
   cd snowflake
   uv run sf gcp-reload '<name>' --dry-run   # prints the pipe's COPY with FILES = ('<name>')
   uv run sf gcp-reload '<name>'             # runs it (ACCOUNTADMIN); refuses a file already Loaded
   ```

   A manual `COPY` keeps its own load history (64 days), apart from the pipe's, so running it
   twice loads once; but it doesn't see the pipe's history, which is why `sf gcp-reload` checks
   `COPY_HISTORY` for a `Loaded` entry before it runs.
4. **Run `gcp check` for the days the file held.** A refused file counts as recovered once any
   load of it is `Loaded`; then the day passes or fails on its rows alone.

The file must still be in the bucket (30 days) and inside `COPY_HISTORY`'s 14 days for the check
to see the recovery.

## 11. Alerts (phase 5 slice 3, ADR 0054)

Two Cloud Monitoring policies email `alert_email` (default: `owner_member`'s address), once when
an incident opens and once when it closes. Email channels need no verification.

**"lhs: Pub/Sub subscription stalled"**: a message has waited more than 10 minutes on
`lhs-transactions-bq`, `lhs-transactions-gcs` or `lhs-gcs-notify-snowflake`. Nothing is lost
for 7 days.

1. Console, Pub/Sub > Subscriptions, the one named in the email: its state says why ("Bucket
   permission denied", "Table not found"; `gcloud pubsub subscriptions describe <name>
   --format='value(state)'` shows `RESOURCE_ERROR`).
2. A lost grant or a deleted bucket or table: `terraform plan` in `terraform/gcp` shows what
   drifted; apply (with the OK). Delivery resumes by itself, the backlog first.
3. `lhs-gcs-notify-snowflake`: Snowflake isn't pulling. `SELECT SYSTEM$PIPE_STATUS(...)` in
   `snowflake/` (or `gcp check`'s header); a paused pipe, a broken integration, or the trial
   over (about 2027-01-08).
4. Once cleared, run `gcp check` for any replayed day whose messages were held.

**"lhs: message dead-lettered"**: a subscription gave up on a message after 5 attempts.

1. Read it without acknowledging it:
   `gcloud pubsub subscriptions pull lhs-transactions-dead --limit 10 --format=json`. The
   attribute `CloudPubSubDeadLetterSourceDeliveryErrorMessage` is the warehouse's reason; a
   `probe` attribute marks a test (`gcp dead-letter`).
2. It is a producer or contract bug: the schema accepted the bytes. Fix the producer; the
   message itself is evidence, not something to re-publish. Acknowledge it when recorded.

**The drills** (proving the alerts, slice 3):

- Dead letter: `uv run gcp dead-letter` in `gcp/` (publishes on 2000-01-01); the email follows
  in 5-10 minutes, and the close about 10 minutes after that.
- Stall (two applies, each with the OK): set `drill_stall_gcs = true` (or `-var`), plan (1 to
  destroy: Pub/Sub's Object Creator on the bucket), apply, wait two minutes for IAM, then
  `uv run gcp stall-drill` in `gcp/` (one message on 2000-01-03; BigQuery gets it at once).
  The email comes 15-20 minutes later. Then `drill_stall_gcs = false`, plan (1 to add), apply:
  the file is written, Snowflake loads it, `gcp stall-drill` passes, and the incident closes.
  Finally `gcp check --from 2026-11-05` must still pass.

## 12. The freshness function (phase 5 slice 4, ADR 0055)

Every hour at :17 UTC, Cloud Scheduler calls `lhs-freshness`, a Cloud Run function that reads
AWS's `done/` markers, BigQuery and Snowflake, with no key on any of them, and logs
`fresh`, `stale` or `error`. **"lhs: clouds disagree (freshness)"** emails when a run isn't
fresh, or when no run has happened for 3 hours.

**Building it** (three applies and one Snowflake step; each apply with the owner's OK):

1. In `terraform/gcp/terraform.tfvars`: `freshness_enabled = true`, `freshness_paused = true`,
   `aws_account_id`, `snowflake_account` (`<org>-<account>`, from `~/.snowflake/connections.toml`).
   Plan and apply: the function, its three service accounts, the schedule (paused) and the
   alert policy (disabled). **On a new project the first apply fails at the function** ("Access
   to bucket gcf-v2-sources-<number>-<region> denied"): Google creates that bucket on the first
   deploy, and the build account's read grant on it can only be made once it exists. Plan and
   apply again; the second apply makes the grant and the function.
2. `terraform -chdir=terraform/gcp output -json freshness_trust` gives the service account's
   unique id (`subject`) and the AWS audience. Put them in `terraform/lakehouse/terraform.tfvars`:
   `gcp_freshness = { subject = "<unique id>", audience = "lhs-freshness-aws" }`. Plan (2 to
   add: the role `lhs-freshness` and its list-only policy) and apply.
3. In `snowflake/`: `uv run sf setup freshness --subject <unique id>` (as ACCOUNTADMIN, the
   `lhs` connection): the service user `LHS_FRESHNESS` with `WORKLOAD_IDENTITY = (TYPE = GCP
   ...)` and a role that reads `LHS_GCP.RAW.TRANSACTIONS` only.
4. Run it once by hand, as yourself (an Owner may invoke it):
   `curl -s -X POST -H "Authorization: Bearer $(gcloud auth print-identity-token)" "$(terraform -chdir=terraform/gcp output -raw freshness_function_uri)"`.
   It answers `freshness fresh: ...`. Its log line is in Logs Explorer under resource "Cloud Run
   Revision", `lhs-freshness`, `jsonPayload.event="lhs_freshness"`.
5. `freshness_paused = false`, plan (the scheduler job and the alert policy change in place),
   apply. **Run it by hand once more just before,** and apply only after every hand-run of the
   last two hours was fresh: the policy counts non-fresh runs over 65 minutes, and an error from
   building (a cloud not yet wired) can still be counted when the policy is enabled. On
   2026-12-17 it was enabled 67 minutes after the last error and still opened an incident, which
   closed 34 s later: two emails for nothing.

**When the alert fires,** the log line's `problems` name the day and the rule:

- `<day>: bigquery N messages, snowflake M`: a day the two warehouses don't agree on. Run
  `gcp check --from <day>`: a file the pipe refused shows there (section 10); a stall shows as
  the stall alert too (section 11).
- `<day>: AWS has not finished it`: a day replayed to GCP that the batch pipeline hasn't
  reached. `lhs_daily` is unscheduled since 2026-12-09, so replay only days on or before the
  newest `done/` marker, or run the pipeline forward.
- `snowflake unreadable`: before `snowflake_until`, the trial's $400 credit may have run out
  early (it ends about 2027-01-08 or at $400). If so, set `snowflake_until` to that day and
  apply: the function then checks AWS and BigQuery only and stops alerting on Snowflake. After
  `snowflake_until` it never connects.
- `aws unreadable`: the lakehouse root was destroyed (ADR 0012) or the role changed. Set
  `freshness_paused = true` and apply until it is rebuilt.
- "no freshness run for 3 hours": the schedule, the function or its build is broken. Cloud
  Scheduler > `lhs-freshness` shows the last attempt and its HTTP status.

**The drill** (slice 4: Snowflake's newest day held back; two applies, each with the OK):
set `drill_stall_gcs = true` and apply (as in section 11), wait two minutes, replay a new day
(`sim stream --sink pubsub --from <day> --speed 0`, a day never replayed before). BigQuery gets
it at once, Snowflake doesn't; after the 30 minutes a day takes to settle, the next hourly run
is stale (the stall alert also fires, at about 15 minutes: expected). Then `drill_stall_gcs =
false` and apply: Snowflake loads the day, the next run is fresh, and the incident closes
about 65 minutes after the last stale run. A hand-run made before Snowpipe has loaded the day
is stale too and restarts that wait (2026-12-17: one at 17:03 moved the close past 18:08). Finally `gcp check --from <day>` and `--from 2026-11-05` must pass.

## 13. A Beam window on Dataflow (phase 5 slice 5, ADR 0053)

A Dataflow job bills by the hour while it runs, so it runs only in a window, and every step
that changes something needs the owner's OK. Signed in: `aws sso login --sso-session lhs`,
`gcloud auth login` and `gcloud auth application-default login`.

1. **Open the window:** `beam_window = true` in `terraform/gcp/terraform.tfvars` (or
   `-var beam_window=true`), `terraform plan` (only the worker's 7 grants are added, once the
   rest exists), apply.
2. **Start:** `scripts/beam_window.sh start`. It refuses with the window closed or a job running,
   seeks `lhs-transactions-beam` to now, builds the wheel and launches `lhs-spend-<UTC time>` on
   one `n1-standard-1`; it waits for RUNNING (a few minutes) and cancels a job that doesn't get
   there. `scripts/beam_window.sh show` prints the command without running it.
3. **Replay one new day** with `sim stream --sink pubsub` (a day never replayed through Pub/Sub,
   on or before AWS's newest `done/` marker, so the freshness function stays fresh). The job's
   rows appear in `lhs_gcp.spend_by_minute` within minutes; most windows close only at the drain.
4. **Drain:** `scripts/beam_window.sh drain`. Every window fires, the job goes to
   `JOB_STATE_DRAINED`, and the script confirms no `lhs-spend` job is active and lists the
   topic's subscriptions (Dataflow's tracking subscription should be gone). A job that won't
   drain within 30 minutes is cancelled rather than left running.
5. **Close the window:** `beam_window = false`, plan (only the grants go), apply.
6. **Check:** `gcp beam-check --job <name> --day D --landing s3://lhs-<acct>-landing` (read-only
   AWS credentials for landing and Spark's tables), then `gcp check --from D` as for any replay.

**If the start fails on capacity** (`ZONE_RESOURCE_POOL_EXHAUSTED` in the job's messages; the
job goes FAILED after about five minutes of retries in one zone, as on 2026-12-18), relaunch in
another zone without replaying the day again: `BEAM_ZONE=us-west1-a BEAM_KEEP_BACKLOG=1
scripts/beam_window.sh start` (the owner's OK again). The backlog's windows then come out late
rather than on time, and the drain adds an empty pane per window; `beam-check` compares totals,
so neither matters.

If the script dies part-way, `scripts/beam_window.sh status` lists what is active, and
`gcloud dataflow jobs list --region us-west1 --status active` is the console-free answer.

## Taking it down

`terraform destroy` in `terraform/gcp` removes everything in the project (dataset and table
included: the data is regenerable, ADR 0012). The project, its billing link and the budget's
billing account stay. To stop all charges for good, shut the project down in the console
(Google keeps it for 30 days, then deletes it).
