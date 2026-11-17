# ADR 0021: Airflow runs on MWAA Serverless, with local Airflow for development and demos

- Status: Accepted (slice 1's gate passed on 2026-11-16, so decision 5's fallback isn't needed)
- Date: 2026-11-16

## Context

Every step of the daily chain exists as a command run by hand in AWS: `sim_run.sh day D`, the
Glue job `lhs-bronze-day`, `dbt_run.sh day D`, `dbt_run.sh reconcile`, plus weekly and monthly
maintenance (silver-gold D9). What's missing is a scheduler that runs them without the owner at
a keyboard ([Airflow design](../airflow-design.md), D1).

The owner's goal for this phase sets the main criterion: the stack runs **unattended for about a
week as a public showcase** (the company website and LinkedIn), with a hiccup log, and **a low
running cost is a selling point**, both for clients who will pay for what the owner builds them
and for the owner running infrastructure as a service. So the orchestrator is judged on what it
costs to leave running, not only on a demo day.

Prices in `us-west-2` (AWS's public price list, read 2026-11-16):

- **Amazon MWAA, `mw1.micro`:** $0.29 an hour, every hour it exists, plus a VPC with private
  subnets and outbound access (a NAT gateway, about $0.045 an hour). About $57 for the week,
  over 90% of the stack's bill.
- **MWAA Serverless** (launched 2025-11): $0.088 per task-hour with a 1-minute minimum, nothing
  while idle, no VPC for Airflow itself. The daily chain costs a few cents a day; the whole
  stack's week is estimated at about $1.30, start-up included.

MWAA Serverless is a different product, not a cheaper tier of the same one: workflows are YAML
(the dag-factory format), there is no Airflow UI, and it ignores much of Airflow's scheduling:
`catchup`, `depends_on_past`, `wait_for_downstream`, `dagrun_timeout`, callbacks, pools,
`trigger_rule`. Retries are capped at 3 with at most 300 s delay, and a task runs for at most
60 minutes. It is also young, so behaviour the docs don't state has to be proven.

## Decision

1. **MWAA Serverless is the deployed orchestrator,** defined in `terraform/lakehouse` (disposable,
   ADR 0012) with two workflows: `lhs_daily` (every 4 hours) and `lhs_backfill` (manual). The
   workflow YAML and code package ship through Terraform like bronze's zip (D6).
2. **Airflow only orchestrates.** Its tasks start ECS tasks and Glue jobs and wait for them; no
   pipeline code runs inside Airflow (ADR 0022). On Serverless this is required, not only tidy:
   its own Python and Bash tasks reach only S3, ECR and CloudWatch.
3. **What Serverless doesn't schedule, the pipeline does.** Catch-up and stop-on-failure come
   from the chain's own watermark (ADR 0023). Alerts come from EventBridge failure events and a
   freshness alarm to SNS email, not callbacks (D7). Maintenance is a gated step inside the daily
   workflow, after the day is marked done, not a separate workflow kept apart by pools (D8):
   `dbt_run.sh maintain` on Sundays, `lhs-bronze-maintenance` on the first of the month (bronze
   D6 unchanged).
4. **Local Airflow (Docker) runs the same YAML** through `dag-factory`, as the development loop
   and the source of UI screenshots and live demos that Serverless can't give.
5. **A gate decides it.** Slice 1 proves on real runs what the design depends on: a code-package
   task reads and writes S3 and passes a value by XCom into an ECS task's command; the skip
   exception skips downstream tasks; `max_active_runs: 1` never lets two runs overlap (slice 1
   found a second run is refused, not queued); `GlueJobOperator`
   works with only the named Glue permissions; ECS tasks run under their own roles. **If the
   gate fails, Airflow runs on MWAA `mw1.micro`** with Airflow-native catch-up (ADR 0007 as
   written), this ADR is superseded, and the owner is asked to raise the budget for that month
   first (about $75; the week alone is over twice the $25 budget).

## Alternatives considered

- **MWAA `mw1.micro`.** Full Airflow with the UI and all its scheduling features, and the
  managed Airflow most teams know. But it bills about $49 a week while idle, needs a NAT gateway
  or VPC endpoints, takes 20-30 minutes to create and delete, needs a versioned DAG bucket (an
  exception to ADR 0012), and creates log groups that outlive `destroy`. For an always-on
  showcase it makes the scheduler the bulk of the bill and contradicts the low-overhead story.
  It stays as the fallback.
- **Self-hosted Airflow on ECS Fargate or EC2.** Every Airflow feature and version, but the
  metadata database, scheduler, API server, upgrades and UI access become ours, at an idle cost
  similar to MWAA. It would build an Airflow platform, which isn't what the project shows.
- **Local Airflow only.** Free, with the full UI, but not a deployment: the schedule runs only
  while the laptop is on, and SSO credentials expire within hours. Kept for development and
  demos.

## Consequences

- The week's bill is dominated by the work itself (Glue, Athena), not by the scheduler. The
  owner quotes the measured figure only after slice 5 replaces the estimates with the bill.
- The orchestrator decides *when*, the data decides *what's next*: a design that would keep
  working on any scheduler, and an interview point.
- No Airflow UI in production: runs are watched in the console, CloudWatch Logs
  (`/lhs/airflow`) and alert emails. The posts use screenshots from local Airflow.
- Workflows are YAML, so per-task logic lives in a small Python code package (`resolve_day`,
  `mark_done`, the maintenance gate) tested with pytest, no network.
- Retries are set per task within Serverless's limits (D5); the watermark's next run is the
  outer retry.
- A failed maintenance alerts but doesn't stop the next day: maintenance never changes data
  (ADR 0018), so the day is final before it runs.
- A young service: the gate's results are recorded in the design doc, and anything it finds
  that the docs didn't say goes in the hiccup log rather than surprising the week.
