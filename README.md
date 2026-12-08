# Lakehouse Showcase

[![ci](https://github.com/hivepeakdata/lakehouse-showcase/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hivepeakdata/lakehouse-showcase/actions/workflows/ci.yml)

An end-to-end lakehouse on AWS built around a simulated expense-management product
(corporate cards, budgets, card transactions).

**Phase 1 (complete, 2026-12-02): batch lakehouse**

1. **Simulator**: a Python simulator that steps through days and emits realistic, deliberately
   messy daily batches (inserts and updates) as parquet. [Design](docs/simulator-design.md)
2. **Landing**: parquet in S3, partitioned by table and date. [Design](docs/s3-landing-design.md)
3. **Bronze**: PySpark (Glue jobs) keeps raw history in Apache Iceberg tables (Glue catalog), one
   partition per landing day. [Design](docs/bronze-design.md)
4. **Silver/Gold**: dbt models on Athena build cleaned, conformed and reporting tables, also in
   Iceberg, reconciled every day against the simulator's truth. [Design](docs/silver-gold-design.md)
5. **Query anywhere**: MotherDuck and DuckDB read the same Iceberg tables through the Glue
   catalog, and a cross-engine check proves they get the same answer as Athena.
   [MotherDuck design](docs/motherduck-design.md)
6. **Orchestration and infra**: Airflow on MWAA Serverless, each step an ECS Fargate task or Glue
   job under its own role, and Terraform. [Design](docs/airflow-design.md)

- **Phase 2 (complete, 2026-12-05):** card transactions replayed through Kafka (MSK Serverless,
  IAM auth) into Iceberg by a Spark Structured Streaming job on Glue, with a watermarked
  aggregate, exactly once across kills and restarts, and a check proving the stream equals the
  batch path row for row. It runs in windows switched by a Terraform variable, about $1.50 an
  hour, and one Airflow workflow (`lhs_stream_window`) runs a window's replay and check end to
  end. [Design](docs/streaming-design.md), [runbook](docs/runbooks/streaming.md)

  ![A landing day arriving through Kafka and Glue streaming](docs/images/streaming/rows-arriving-2026-12-04.png)
- **Phase 3 (complete, 2026-12-08):** CI on every push with no cloud credentials; data
  contracts generated from the simulator's spec, with enforced dbt contracts on gold and a CI
  gate on breaking changes; PII masked in gold, with raw values in a restricted database that
  only two roles can read, column by column, through Lake Formation tags in hybrid mode; Kafka
  messages in Avro under the Glue Schema Registry. [Design](docs/phase3-design.md)
- **What it costs:** about $0.14 a day with the stack up and the daily run scheduled, about
  $1.46 an hour while streaming, $23 gross from the first charge to 2026-12-08, from Cost
  Explorer with sources and dates, plus labelled estimates for scale 1, hourly runs and
  always-on streaming. [Cost write-up](docs/cost.md)
- **Phase 4 (designed 2026-12-08):** every gold column described and every metric defined once,
  then Claude answering questions in plain language through read-only tools on masked gold
  (Amazon Bedrock, no keys), scored against the simulator's truth; optionally Snowflake's
  Cortex Analyst on the same questions. [Design](docs/phase4-design.md)
- **Later:** Snowflake and Databricks on the same tables, reusing MotherDuck's access pattern (one
  read-only role per engine, one shared read policy). Moved out of phase 1 on 2026-12-02:
  MotherDuck already shows an engine outside AWS reading the lakehouse with the same answer as
  Athena.

Decisions are recorded in [docs/adr](docs/adr).

Built with Claude Code as a pair programmer. I set the requirements, made the design decisions
recorded in the ADRs, and reviewed and ran every step against real AWS.

## Running the showcase

The AWS side is three Terraform roots ([design](docs/s3-landing-design.md)). `bootstrap` (the
state bucket) and `org` (the member account, Identity Center, SCPs, CloudTrail, budget) are set up
once and never destroyed. `lakehouse` (buckets, roles, Glue jobs, the ECS cluster and image
repository, the Airflow workflows, alerting) is disposable: every byte in it can be regenerated
from the simulator's seed
([ADR 0012](docs/adr/0012-disposable-infrastructure-because-data-is-regenerable.md)).

The pipeline runs itself: two MWAA Serverless workflows, `lhs_backfill` (manual: the history up
to a day) and `lhs_daily` (scheduled: the next day after the last completed one, up to yesterday
in UTC), start ECS tasks and Glue jobs and wait for them
([ADR 0021](docs/adr/0021-airflow-runs-on-mwaa-serverless-with-local-airflow-for-development.md),
[0022](docs/adr/0022-pipeline-steps-run-as-ecs-tasks-under-their-own-roles.md),
[0023](docs/adr/0023-daily-runs-take-the-next-day-from-the-chains-own-watermark.md)).

One-time set-up: follow [the account runbook](docs/runbooks/aws-account-setup.md), then copy
`example.backend.hcl` to `backend.hcl` and `example.tfvars` to `terraform.tfvars` in each root and
fill them in (both are gitignored). In `terraform/lakehouse/terraform.tfvars`, `alert_email` is
where failure alerts go. Docker with buildx is needed for the image.

### Start

About an hour from nothing to a backfilled, reconciled lakehouse at scale 0.1. The details,
timings and what can go wrong are in [the showcase runbook](docs/runbooks/showcase.md).

```bash
aws sso login --sso-session lhs
cd terraform/lakehouse
terraform init -backend-config=backend.hcl
rm -f image.auto.tfvars               # after a destroy it names an image that no longer exists
terraform apply                       # the stack, with no task definitions yet
AWS_PROFILE=lhs-showcase-admin ../../scripts/image_push.sh   # builds HEAD, writes image.auto.tfvars
terraform apply                       # the task definitions, pinned to the pushed digest
```

Confirm the SNS subscription email ("AWS Notification - Subscription Confirmation") that the first
apply sends to `alert_email`. Then load the history up to the day before launch (about 40
minutes):

```bash
export AWS_PROFILE=lhs-showcase-admin AWS_REGION=us-west-2
aws mwaa-serverless start-workflow-run --workflow-arn "$(terraform output -json workflow_arns | jq -r .lhs_backfill)" \
    --override-parameters '{"as_of": "<yesterday, UTC>", "scale": "0.1"}'
```

When it has succeeded, schedule the daily runs: set `daily_schedule = "0 */4 * * *"` in
`terraform.tfvars` and `terraform apply`. That also turns on the freshness alarm's emails. Each
run processes at most one day, so a day's data lands early the next morning (UTC), and missed
days are caught up one per run.

### Watch

- **Did yesterday's day complete?** `aws s3 ls s3://lhs-<acct>-ops/airflow/done/`: one marker per
  day, written only after reconciliation against the simulator's truth passed.
- **Runs and tasks:** the MWAA Serverless console (Workflows, then a run), or
  `aws mwaa-serverless list-workflow-runs --workflow-arn <arn>` and `list-task-instances`.
- **Logs:** `/lhs/airflow` (the workflows), `/lhs/ecs/{sim,dbt,reconcile}` (the scripts),
  `/lhs/glue/bronze`; every failure, retry and timeout event goes to `/aws/events/lhs-airflow`.
- **Alerts** arrive by email without looking: a task that failed all its attempts, and the
  freshness alarm if no day completed for 30 hours. A failed day is retried whole by the next
  run; nothing needs doing unless it keeps failing.
- **The data:** query `lhs_silver` and `lhs_gold` in Athena, in workgroup `lhs-dbt`, or from
  MotherDuck and DuckDB through the same Glue catalog ([motherduck](motherduck)).
- **The Airflow UI** (MWAA Serverless has none): `airflow/local/run.sh` runs the same workflows in
  local Docker Airflow ([airflow/local](airflow/local)).

### Stop

Unschedule first, then destroy (a workflow with an active run can't be deleted):

```bash
# terraform.tfvars: remove daily_schedule (or set it to null), then
terraform apply
aws mwaa-serverless list-workflow-runs --workflow-arn <arn>   # each workflow: wait until none is RUNNING
terraform destroy
```

This removes everything in `lakehouse`, data included; the account, sign-in, guardrails, budget
and Terraform state stay. Starting again with the same steps gives the same silver and gold
tables, row for row (checked in the Airflow slice 4 drill), because the simulator is
deterministic and every step is idempotent.

### By hand

Every step is also a command, for debugging or running without Airflow:
`scripts/sim_run.sh day <D>` (simulator to landing,
[ADR 0011](docs/adr/0011-upload-replaces-each-days-folder-and-pushes-state-last.md)), the Glue
jobs `lhs-bronze-backfill`, `lhs-bronze-day` (`--landing-date`) and `lhs-bronze-maintenance`
(`aws glue start-job-run`), and `scripts/dbt_run.sh day <D> | backfill | reconcile | maintain`.
Run them in order for one day at a time, and not while a workflow run is active (the simulator's
state allows one run at a time).

**dbt profiles** (silver and gold; the roles exist once `terraform/lakehouse` is applied). dbt
runs with whichever role the caller's credentials are: `lhs-dbt` for the pipeline, `lhs-reconcile`
only for the truth tests ([ADR 0017](docs/adr/0017-reconciliation-reads-truth-through-a-test-only-role-and-dbt-target.md)).
Add to `~/.aws/config`, like `lhs-simulator` in the runbook (step 10):

```ini
[profile lhs-dbt]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-dbt
source_profile = lhs-showcase-admin
region = us-west-2

[profile lhs-reconcile]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-reconcile
source_profile = lhs-showcase-admin
region = us-west-2

[profile lhs-motherduck]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-motherduck
source_profile = lhs-showcase-admin
region = us-west-2

[profile lhs-agent]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-agent
source_profile = lhs-showcase-admin
region = us-west-2
```

**MotherDuck and DuckDB** read silver and gold through the Glue Iceberg REST catalog as
`lhs-motherduck`, read-only, with no access keys (ADRs 0026-0027): see [motherduck](motherduck).

**The agent** (phase 4) is an MCP server in [agent](agent) that Claude Code starts from
`.mcp.json`. It reads masked `lhs_gold` as `lhs-agent` and reaches Claude through Bedrock under
IAM (ADRs 0044-0045). The first model call needs the runbook's step 12.

If the first `sim_run.sh` after a rebuild fails with `InvalidClientTokenId`, the CLI is reusing
a cached session for the old writer role (a recreated role gets a new internal id). Delete the
`~/.aws/cli/cache` file that mentions `lhs-simulator-writer`, or wait for it to expire.
