# Airflow design (orchestrating the daily chain)

Status: decided (2026-11-16): the owner accepted every recommendation below, D4's
sub-decision included (a failed reconciliation stops the line), and bronze maintenance stays
monthly (D8). Recorded in ADRs 0021-0023. D1 holds only if slice 1's gate passes.
Depends on: [silver and gold design](silver-gold-design.md) (complete; D9 fixes the interface),
[bronze design](bronze-design.md) (complete), ADR 0007 (daily runs from saved state, catch-up is
Airflow's job), ADR 0009 (roles, Identity Center), ADR 0010 and 0017 (truth readable only by the
test role), ADR 0011 (upload order, one run at a time), ADR 0012 (disposable infrastructure),
ADR 0018 (each layer maintained by the engine that writes it)

## Purpose

Run the pipeline every day without the owner at a keyboard. Each day it simulates the day,
loads it to bronze, builds silver and gold, checks silver against truth, and maintains the
tables. Each step starts only after the previous one succeeded. Missed days are caught up in
order, transient failures are retried, and real failures are reported.

**The goal that shapes this phase (owner, 2026-11-16):** the stack runs **unattended for about a
week as a public showcase**: the first project on the owner's company website, with LinkedIn
posts. Hiccups are documented, and **a low running cost is a selling point**. That cost story
should work both for clients who will pay for what the owner builds them and for the owner
running someone else's infrastructure as a service. So the orchestrator is judged on what it
costs to leave running, not only on a demo day, and the phase ends with a measured week: real
costs from the bill and a hiccup log.

Every step already exists as a command that has been run by hand in AWS
([silver-gold slice 6](silver-gold-design.md#as-built-slice-6-2026-11-14-to-2026-11-15)). This
phase adds only the scheduler, the place the commands run, and the identity each one runs as.
It changes none of the commands' semantics. It does not add CI, engine access (Snowflake,
Databricks, MotherDuck), streaming, Lake Formation, or anything publicly reachable: the
showcase is the write-up, screenshots, the hiccup log and the cost figures, not a public endpoint.

## What exists today

- **The interface (silver-gold D9), fixed:** a daily chain, serial (`max_active_runs=1`), each
  step only after the previous one succeeded:

  ```
  sim_run.sh day D  →  Glue lhs-bronze-day --landing-date D  →  dbt_run.sh day D  →  dbt_run.sh reconcile
     lhs-simulator-writer        lhs-bronze (Glue's own role)        lhs-dbt              lhs-reconcile
  ```

  plus `dbt_run.sh maintain` (weekly, silver-gold D6) and the Glue job `lhs-bronze-maintenance`
  (after the backfill and then monthly, bronze D6). For a fresh stack: `sim_run.sh backfill`,
  `lhs-bronze-backfill`, `dbt_run.sh backfill`, `reconcile`.
- **Credentials come from the caller.** `dbt_run.sh` assumes no role and reads whatever
  credentials it is given. `sim_run.sh` is almost the same, with one difference: it defaults
  `AWS_PROFILE` to `lhs-simulator` when the variable is unset, and no such profile exists in a
  container (see D3).
- **What the steps take** (scale 0.1, measured in earlier slices): `sim_run.sh day` a few
  minutes (not timed separately); `lhs-bronze-day` 94-120 s on 2 G.1X workers, about 50 s of
  it start-up; `dbt_run.sh day` about 4.5 minutes (156 nodes); `reconcile` about 1 minute
  (20 tests); `dbt_run.sh maintain` about 4 minutes; `lhs-bronze-maintenance` about 200 s.
  The backfill: simulator upload a few minutes, `lhs-bronze-backfill` 530-660 s,
  `dbt_run.sh backfill` 3-4 minutes.
- **Idempotence, already proven:** rerunning day D leaves landing (ADR 0011), bronze (ADR 0014,
  with the commit guard) and silver and gold (silver-gold slice 6) unchanged. `dbt_run.sh day D`
  reads min(W+1, D) to D per model, so skipping dbt on a day and running the next catches up,
  and the upper bound means a run for D always means the same thing.
- **Ordering constraints:**
  - `sim day D` refuses to run without the snapshot for D−1 (ADR 0007) and keeps the last 7
    snapshots (`state_days_kept`), so days must run in order, and a day more than 7 days old
    can't be rerun without a fresh backfill;
  - `sim_run.sh` must never overlap itself: two runs would race on state (ADR 0011);
  - each Glue job has `max_concurrent_runs = 1`. Starting `lhs-bronze-day` right after a run
    reports `SUCCEEDED` can briefly fail with `ConcurrentRunsExceededException`; a retry a few
    seconds later works (silver-gold slice 6);
  - maintenance must not overlap a write to the same tables (Iceberg commits would conflict;
    bronze's commit guard fails the run rather than overwrite).
- **Roles** in `terraform/lakehouse/iam.tf`: `lhs-simulator-writer`, `lhs-dbt` and
  `lhs-reconcile` are trusted by the Identity Center admin role only (the comment says "Airflow's
  role is added when Airflow exists"); `lhs-bronze` is trusted by `glue.amazonaws.com`.
- **Infrastructure:** `terraform/lakehouse` is destroyed (ADR 0012). It holds no VPC: nothing
  so far has needed one. Whether the member account still has its default VPC in `us-west-2`
  was not checked (the read-only SSO session had expired); slice 1 checks.
- **Budget:** `lhs-monthly-cost`, $25 a month, email alerts (management account).

## Proposed architecture

With the recommendations below (D1 B, D2 B, D3 A, D4 B):

```
              MWAA Serverless (workflows lhs_daily, lhs_backfill), defined in terraform/lakehouse
              YAML + code package from s3://lhs-<acct>-airflow/   EventBridge Scheduler: every 4 h
              execution role lhs-airflow: start tasks and jobs, read/write run markers, no data access
                              │
 lhs_daily: resolve_day ─► sim ─► bronze ─► dbt_day ─► reconcile ─► mark_done ─► maintenance (if due)
   picks D = last done day + 1 (if D ≤ yesterday, UTC), else skips the run
                 │          │        │          │
                 ▼          ▼        ▼          ▼
         ECS Fargate     Glue     ECS Fargate  ECS Fargate
         sim_run.sh day  lhs-     dbt_run.sh   dbt_run.sh
         D               bronze-  day D        reconcile
         task role       day      task role    task role
         lhs-simulator-  (job     lhs-dbt      lhs-reconcile
         writer          role)
   one image (ECR): the repo, uv, the simulator and dbt environments, the AWS CLI
   logs: /lhs/airflow, /lhs/ecs/<step>, /lhs/glue/bronze
   EventBridge (run or task failed, up for retry) and a freshness alarm → SNS → email
```

- **Airflow only orchestrates.** No pipeline code runs inside Airflow; its tasks start ECS
  tasks and Glue jobs and wait for them. On MWAA Serverless this is not only tidy but required:
  its own Python and Bash tasks can reach only S3, ECR and CloudWatch, so they couldn't run the
  scripts (which call STS, Athena, Glue) even if the dependencies fitted.
- **Each step runs as its own role,** the same role the owner assumes from the CLI today
  (ADR 0009, item 4: "Locally the owner assumes the same role the scheduler will use").
- **The workflow calls the same commands as the laptop.** `sim_run.sh` and `dbt_run.sh` run in
  a container built from the repo, with the same arguments.
- **The day to process comes from the chain's own watermark** (D4), because MWAA Serverless
  ignores Airflow's catch-up settings.
- **Local Airflow** (Docker) runs the same YAML for development, and for the UI screenshots and
  live demos MWAA Serverless doesn't have (D1).

## Decisions

### D1. Where Airflow runs

Checked on 2026-11-16 against AWS's public price list for MWAA in `us-west-2` (the bulk JSON at
`pricing.us-east-1.amazonaws.com`), the MWAA Serverless user guide (parameter support,
operators, Jinja variables, quotas, monitoring), the EventBridge event reference, the
CloudFormation reference and AWS's announcements (MWAA supports Airflow 2.11, 3.0.6, 3.2.1 and,
since 2026-09, 3.3.1).

| Option | For | Against |
|---|---|---|
| A. Amazon MWAA, smallest class (`mw1.micro`), in `terraform/lakehouse` | The managed Airflow most teams know: full Airflow (3.x) with the UI, Python DAGs, **all** of Airflow's scheduling (catch-up, `depends_on_past`, callbacks, pools). `mw1.micro` (1 vCPU and 3 GB for the scheduler/worker, 3 concurrent tasks, up to 25 DAGs) fits a serial chain of four tasks | **Bills every hour it exists:** $0.29/hour in `us-west-2`, about $49 for a week and $209 for a month. **Needs a VPC** with private subnets and outbound access (a NAT gateway, about $0.045/hour, so about $8 a week, or VPC endpoints). **For the week-long showcase that is about $56, over 90% of the stack's bill**, and it contradicts the low-overhead story the showcase is meant to tell. Slow to create and delete (typically 20-30 minutes each). Its DAG bucket must have versioning on (an exception to ADR 0012, item 3). MWAA creates its own log groups, which outlive `destroy` |
| **B. MWAA Serverless** (launched 2025-11) | **Pay per task:** $0.088 per task-hour with a 1-minute minimum, nothing while idle; the daily chain costs a few cents a day (Cost). **No VPC or NAT** for Airflow itself. Airflow 3 on Python 3.12, scheduled by EventBridge Scheduler. Supports the Amazon provider's operators out of the box, `EcsRunTaskOperator` and `GlueJobOperator` included, plus Python and Bash tasks from a code package. `{{ ds }}`, `{{ params }}` and `ti.xcom_pull` templating; `max_active_runs`; `retries`. Logs go to a log group **we** name; run and task state changes (failed, up for retry, timeout) go to EventBridge. A CloudFormation resource type exists (`AWS::MWAAServerless::Workflow`, since 2026-01), so Terraform can manage it (D6) | **Workflows are YAML** (the DAG-factory format), not Python DAG files. **No Airflow UI:** runs are watched in the console and CloudWatch. **Much of Airflow's scheduling is ignored:** `catchup`, `depends_on_past`, `wait_for_downstream`, `dagrun_timeout`, every callback, `pool`, `trigger_rule`, `retry_exponential_backoff`, `deferrable`. `start_date` must be in the future. Retries are capped at 3 with a delay of at most 300 s, and each task runs for at most 60 minutes. So ADR 0007's "catch-up is Airflow's job" can't be delivered as written; D4 replaces it with the chain's own watermark. Young service: behaviour not stated in the docs must be proven (slice 1) |
| C. Self-hosted Airflow on ECS Fargate (or one EC2 instance) | Full control, any Airflow version, all of Airflow's features | Everything MWAA does becomes ours: a metadata database (RDS or Postgres with a volume), scheduler, API server, triggerer, a way to reach the UI, upgrades. Always-on cost similar to `mw1.micro` once a database is counted, plus the operations work. Not the subject of the project |
| D. Airflow in Docker on the laptop (Astro CLI, Airflow's `docker compose`), tasks still in AWS | Free, starts in a minute, full UI, and it can load the same YAML through the `dag-factory` library | Not a deployment: the schedule only runs while the laptop is on, and the owner's SSO credentials expire within hours |

**Recommendation: B as the deployed orchestrator; D as the development loop and the source of
UI screenshots and live demos; A as the fallback** if slice 1 shows B can't deliver what D4 and
D5 need.

- **Why B:** for a stack that stays up for a week, Airflow's cost is the one item that dwarfs
  everything else, and B removes it: about $56 a week (A plus NAT) becomes about 25 cents
  (Cost). The cost story for the showcase follows directly: the whole lakehouse, scheduled and
  self-checking, runs for well under a few dollars a week, because nothing bills while idle.
- **What B costs in design:** the scheduling features ADR 0007 relied on don't exist there, so
  D4 gets "catch up in order, stop on failure" from the pipeline's own watermark instead of from
  Airflow. That is the same move D9 made for dbt (the watermark lives in the data, not in a
  scheduler's state), and it would keep working on any scheduler. It is also a good interview
  point: the orchestrator decides *when*, the data decides *what's next*.
- **What D adds:** the UI B lacks, for the posts and demos (grid and graph views of the same
  workflow), and a free loop for writing the YAML. Same file, loaded by `dag-factory`; slice 3
  checks that the YAML MWAA Serverless accepts also loads there.
- **The fallback:** if slice 1's gate fails, A. That changes D4 back to Airflow-native catch-up
  (ADR 0007 as written) and D5 and D7 to their Airflow forms. **A week on A costs about $56 plus
  the rest of the stack, so a month with the showcase week no longer fits the $25 budget**
  (about $75 would cover it). Changing the budget is in `terraform/org` and is the owner's call.
- **Why not C:** it builds an Airflow platform, which isn't what the project is showing, and
  costs about the same as A when idle.

### D2. How tasks run the scripts

| Option | For | Against |
|---|---|---|
| A. `BashOperator` running the scripts inside Airflow | The obvious first answer | **Not possible on MWAA Serverless:** its Bash and Python tasks reach only S3, ECR and CloudWatch, not STS, Glue or Athena. On MWAA (A), `requirements.txt` installs into Airflow's own environment under Airflow's constraints, and dbt-core's pins clash with them (the known MWAA pain point), and every step would run as one role |
| **B. One ECS Fargate task per step** (`EcsRunTaskOperator`), from one container image holding the repo and its uv environments | **The same command as the laptop**, built from the same lockfiles, isolated from Airflow's Python. **Each task definition has its own task role** (D3). Steps get the CPU and memory they need. The image runs under any orchestrator (MWAA Serverless, MWAA, local Airflow) or by hand with `aws ecs run-task`, so D1's fallback costs no task code. ARM64 Fargate is cheaper and matches the owner's Apple-silicon laptop for builds | An image to build and push (D6), an ECR repository, an ECS cluster, task definitions and a small VPC. Fargate start-up adds about 30-60 s per task |
| C. astronomer-cosmos: one Airflow task per dbt model and test | Per-model retries and visibility | Bypasses D9's script (bounds, artifacts, the "reconcile must run a test" check); ~160 tasks per day; and Cosmos isn't among MWAA Serverless's operators (it would need packaging and still couldn't reach Athena from a Serverless task) |
| D. `ExternalPythonOperator` / virtualenv in the worker | Avoids the dependency clash on MWAA | Same network limit as A on Serverless; one role for every step |

**Recommendation: B, ECS Fargate tasks for `sim_run.sh` and `dbt_run.sh`, and
`GlueJobOperator` for the Glue jobs** (which already run in AWS; Airflow only starts them and
waits).

- **Task definitions:** `lhs-sim` (role `lhs-simulator-writer`), `lhs-dbt` (role `lhs-dbt`, used
  for `day`, `backfill` and `maintain`) and `lhs-reconcile` (role `lhs-reconcile`). The command is
  passed by the workflow (`["scripts/dbt_run.sh", "day", "<D>"]`, D from D4's `resolve_day`).
  Sizes started at 1 vCPU/4 GB; slice 2 measured them, and slice 3 set 0.5 vCPU / 1 GB for every
  task definition, with a 2 vCPU / 4 GB override for the simulator backfill.
- **The image:** Debian slim, the AWS CLI v2, uv, the repo at a commit, and
  `uv sync --frozen` for `simulator/` and `dbt/` at build time, so a run downloads nothing.
  `spark/` is not needed (bronze runs in Glue). The commit is a label on the image.
- **Networking:** Fargate tasks run in public subnets with a public IP (outbound only; the
  security group allows no inbound), so no NAT gateway is needed, and an S3 gateway endpoint
  keeps S3 traffic off the internet path. The public IPv4 charge applies only while a task runs.
- **Cosmos stays a later option** if per-model visibility in Airflow becomes the point of a
  demo; dbt's `run_results.json` in `ops/dbt/` already records per-model results and timings.

### D3. How each task gets its role

MWAA Serverless runs each workflow as **one** IAM execution role, shared by its tasks; there is
no per-task role. The ECS tasks bring their own roles, so the split survives.

| Option | For | Against |
|---|---|---|
| **A. One ECS task role per step, using the existing roles:** add `ecs-tasks.amazonaws.com` (with `aws:SourceAccount`) to the trust of `lhs-simulator-writer`, `lhs-dbt` and `lhs-reconcile`, keep the Identity Center trust; the workflows' execution role (`lhs-airflow`) can start tasks and pass those three roles, and has **no data access** | The roles and policies the owner exercised by hand are the ones the pipeline uses; nothing is widened. `dbt_run.sh day` runs in a process with only `lhs-dbt`'s credentials, so ADR 0017's "the step that builds silver never holds credentials that can read truth" holds per process. The same design works on MWAA (A) and local Airflow | `lhs-airflow` can start a task as `lhs-reconcile` (it must, to run reconciliation), so whoever controls the workflow definitions can run a command with truth access. True of any orchestrator; the boundary is between steps, not between the orchestrator and the roles |
| B. A separate workflow for reconciliation, with its own execution role that can read truth | Uses Serverless's own isolation unit | Moves the ordering between workflows (the daily workflow would have to start the reconcile workflow and wait for it), and with D2 B the Serverless task doesn't read truth itself anyway: the ECS task does. Two roles to manage for no gain |
| C. One execution role with the union of all permissions | Simplest | **Breaks ADR 0010 and 0017:** the role that builds silver could read truth |

**Recommendation: A.**

- **`lhs-airflow` (the execution role of both workflows)** gets: what MWAA Serverless documents
  for execution roles (its log group, the workflow bucket read); `ecs:RunTask` on the three task
  definitions (by family), `ecs:DescribeTasks` and `ecs:StopTask` on the cluster's tasks;
  `iam:PassRole` on exactly the three task roles and the task execution role, with
  `iam:PassedToService = ecs-tasks.amazonaws.com`; `logs:GetLogEvents` on the ECS log groups;
  `glue:StartJobRun`, `glue:GetJobRun`, `glue:GetJobRuns`, `glue:BatchStopJobRun` on
  `lhs-bronze-day`, `lhs-bronze-backfill` and `lhs-bronze-maintenance`; read and write under
  `s3://lhs-<acct>-ops/airflow/` (D4's run markers, nothing else in ops);
  `glue:GetJob` on the same jobs (slice 1: Serverless's operator checks the job exists before
  starting it; still no `UpdateJob`). No `cloudwatch:PutMetricData`: slice 1 found Serverless
  tasks can't reach the metrics endpoint, so D7's metric comes from a log metric filter. Nothing
  on the data buckets, the Glue catalog or Athena. The workflow passes only the job name.
- **A task execution role** (`lhs-ecs-execution`: pull from the ECR repository, write the ECS
  log groups) separate from the task roles, as ECS intends.
- **Trust:** each step role's trust becomes two statements: the existing Identity Center admin
  pattern (CLI profiles keep working) and `ecs-tasks.amazonaws.com` with `aws:SourceAccount`
  and `aws:SourceArn` `arn:aws:ecs:us-west-2:<acct>:*` (slice 2: ECS supports `aws:SourceArn`
  for task roles but not naming a cluster, so the account's ECS resources is the narrowest).
- **`sim_run.sh`'s profile default:** in the container there is no `lhs-simulator` profile, and
  `AWS_PROFILE` can't be unset by a task definition. Slice 2 changes the default to apply only
  when no other credentials are present (for example, not when ECS's
  `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` is set), so the script matches D9's rule
  ("credentials come from the caller") everywhere and stays the same command locally. It is a
  bug fix needed by this phase, which CLAUDE.md allows; it is recorded in the S3 landing doc's
  as-built notes when made.

### D4. Which day a run processes: catch-up and backfill

ADR 0007 decision 4 says catch-up is Airflow's job (`catchup=True`, `depends_on_past=True`,
`max_active_runs=1`, one run per day). MWAA Serverless ignores `catchup`, `depends_on_past`
and `wait_for_downstream`, and its `start_date` must be in the future, so the schedule can't
create runs for past days. The day has to come from somewhere else.

| Option | For | Against |
|---|---|---|
| A. Airflow-native: logical date D = `{{ ds }}`, `catchup=True`, `depends_on_past` and `wait_for_downstream` on the first task | Exactly ADR 0007; reruns are "clear this run" in the UI | **Only on MWAA (D1 A) or local Airflow.** On Serverless the settings are ignored: missed days are never run, and a failed day doesn't stop the next |
| **B. The chain's own watermark:** a first task, `resolve_day`, reads the last day the whole chain completed (a marker `s3://lhs-<acct>-ops/airflow/done/<D>` written by the `mark_done` task after `reconcile`) and processes D = that day + 1, if D ≤ yesterday (UTC); otherwise it skips the run. The workflow runs every 4 hours with `max_active_runs: 1` | **Catch-up in order:** after a gap, each run takes the next missing day (up to 6 days a day; see the self-trigger note). **Stop the line:** a failed day leaves no marker, so the next run retries the *same* day, never D+1 (what `depends_on_past` gave). **Idempotent by construction:** a day is redone whole, which every step already supports. The state lives in S3 beside the simulator's own state, not in a scheduler, so it survives `destroy`/`apply` the same way and works under any orchestrator. It is D9's watermark idea applied to the whole chain | The run's identity is the day it resolved, not Airflow's logical date, so Airflow's run history doesn't line up with landing days (the marker and the run's logs say which day). Three small tasks of our own (`resolve_day`, `mark_done`, the maintenance gate) in the code package. A no-op run every 4 hours costs 1 minute of task time each (Cost) |
| C. Logical date D = `{{ ds }}` of a daily run, no catch-up | Simplest | A missed or failed day is never redone automatically; the simulator then refuses every later day (no D−1 snapshot), so one failure stops the pipeline for good until someone intervenes |

**Recommendation: B, plus a manual backfill workflow.**

- **`resolve_day`** (a Python task in the code package; S3 is reachable from Serverless tasks):
  lists `ops/airflow/done/`, takes the latest day L, and returns D = L + 1 by XCom if D is at most
  yesterday in UTC; otherwise it raises Airflow's skip exception, so the rest of the run is
  skipped (the default `all_success` rule skips downstream tasks of a skipped task). It also
  skips if a `ops/airflow/backfill-running` marker exists. Every later task reads D with
  `{{ ti.xcom_pull(task_ids='resolve_day') }}`.
- **`mark_done`** (Python task) writes `ops/airflow/done/<D>` after `reconcile` succeeded, and
  logs a `done` line for D, which a metric filter on `/lhs/airflow` turns into a CloudWatch
  metric (D7's freshness alarm; slice 1 found tasks can't call `PutMetricData`).
- **"Yesterday" caps the pace at one simulated day per real day,** so the showcase week shows
  the data for each calendar day landing early the next morning. A backfill to the day before
  launch makes the simulated and real calendars line up.
- **Sub-decision for the owner: does a failed reconciliation stop the line?** With `mark_done`
  after `reconcile`, yes: the day is redone every 4 hours until reconciliation passes (each
  attempt costs about 15 minutes of task time; rerunning sim, bronze and dbt for D changes
  nothing). Recommendation: yes. A silver bug compounds daily, and reconciliation is the
  evidence the showcase is built on. The alternative is `mark_done` before `reconcile`, which
  keeps data flowing while divergence goes unnoticed until someone reads the alert.
- **No self-trigger:** a run can't start the next one to speed up a long catch-up. Slice 1
  found that Serverless refuses a second run while one is active instead of queueing it. Not
  needed for the week; a catch-up demo would shorten the schedule instead.
- **`lhs_backfill`** (mode `Manual`, started with override parameters `scale` and `as_of`):
  writes `backfill-running`, then `sim_run.sh backfill`, `lhs-bronze-backfill`,
  `dbt_run.sh backfill`, `reconcile`, `lhs-bronze-maintenance`, `dbt_run.sh maintain`, then
  writes `done/<as_of>` and removes `backfill-running`. The initial history (~2,500 days) is one
  bulk run per layer (bronze D6, silver-gold D3), never 2,500 workflow runs. `lhs_daily` stays
  unscheduled (Terraform variable `daily_schedule` null, trigger mode `manual_only`) until the
  first backfill has finished.
- **The 7-snapshot limit:** a pause longer than 7 days still catches up (each day needs only
  the D−1 snapshot, which the previous run wrote). What can't be done is rerunning one day older
  than the 7 kept snapshots: deleting newer markers to force it fails in `sim_run.sh`, and a
  fresh backfill is the answer.
- **ADR 0007 is amended, not broken:** its rule ("catching up is the scheduler's job, one run
  per day, in order, stopping on failure") is kept. Only the mechanism changes, from Airflow's
  settings to the chain's watermark (ADR 0023).

### D5. Retries, timeouts and concurrency

MWAA Serverless validates `retries` (0-3), `retry_delay` (at most 300 s) and
`execution_timeout` (at most 3,600 s), and ignores `retry_exponential_backoff`, pools,
`dagrun_timeout` and `deferrable`.

| Option | For | Against |
|---|---|---|
| A. One default for every task | One line | Retries a deterministic dbt test failure for nothing; too slow for Glue's few-second blip |
| **B. Per task, from each step's failure modes, relying on idempotence** | Each retry is safe because each step is idempotent (ADR 0011, ADR 0014, D9) | A small table to keep up to date |
| C. Retries inside the scripts | Works without Airflow | Hides failures from the run history; the scripts' contract (exit non-zero) is simpler |

**Recommendation: B, within Serverless's limits.**

| Task | Retries | Delay | `execution_timeout` | Why |
|---|---|---|---|---|
| `resolve_day`, `mark_done` | 2 | 60 s | 5 min | S3 errors |
| `sim` (`sim_run.sh day`) | 1 | 120 s | 20 min | Network or S3 errors; rerun is byte-identical (ADR 0011) |
| `bronze` (`lhs-bronze-day`) | 3 | 30 s | 25 min (job timeout is 20) | `ConcurrentRunsExceededException` right after a previous run (slice 6), Glue capacity; the commit guard makes reruns safe |
| `dbt_day` | 1 | 120 s | 30 min | Transient Athena errors; each model resumes from its own watermark |
| `reconcile` | 1 | 120 s | 15 min | Transient Athena errors only; a real divergence fails twice (cheap) |
| `dbt_maintain`, `bronze_maintenance` | 1 | 300 s | 30 min | As above; their guards fail the run if data would change |

- **Beyond the task retries, D4 is the outer retry:** a day that fails all its attempts is tried
  again by the next scheduled run, 4 hours later. So a transient AWS problem lasting hours heals
  without anyone acting, and the hiccup log records it.
- **No duplicate ECS tasks on retry:** `EcsRunTaskOperator`'s `reattach=True` finds a still
  running task instead of starting a second one, which matters for `sim_run.sh` (never two at
  once, ADR 0011). Whether Serverless passes that parameter through is checked in slice 1; if it
  doesn't, the 20-minute timeout with one retry is the bound, and `sim_run.sh` is idempotent
  even when a timed-out task was still uploading (the retry rewrites the same bytes).
- **Concurrency:** `max_active_runs: 1` on both workflows. Pools are ignored, so the backfill and
  the daily workflow are kept apart by the `backfill-running` marker (D4) and by `lhs_daily`
  being `Disabled` during the first backfill; bronze's commit guard and `sim_run.sh`'s state
  order are the safety net.
- **No run-level timeout** (`dagrun_timeout` is ignored); the per-task timeouts bound a run to
  about 2.5 hours, and D7's freshness alarm catches a run that never finishes.

### D6. Shipping workflow code and the task image

**Workflow code.** `airflow/` becomes a uv project like the others:

- `airflow/workflows/lhs_daily.yaml` and `lhs_backfill.yaml`: the YAML MWAA Serverless runs
  (at most 50 KB each, the quota);
- `airflow/src/lhs_airflow/`: the code package: `resolve_day`, `mark_done`, the maintenance
  gate, using boto3 only (pre-installed on Serverless);
- `airflow/tests/` (pytest, no network): the YAML parses and loads as a DAG through
  `dag-factory`, the task graph is the chain, every task's retries and timeout are within
  Serverless's limits and match D5, each ECS task uses its own task definition, and
  `resolve_day`'s rules (next day, the yesterday cap, the backfill marker) with a stubbed S3.

| Option for deploying workflows | For | Against |
|---|---|---|
| **A. Terraform:** the YAML files and the zipped code package as `aws_s3_object`s in a bucket `lhs-<acct>-airflow`, and the workflow resource itself in Terraform | `apply` alone ships the workflows, as it ships bronze's zip (bronze D7, ADR 0012); a change shows in `plan` | A workflow change is an `apply`, so each needs the owner's OK (CLAUDE.md). **The `hashicorp/aws` provider version pinned here (6.73) may not have a native MWAA Serverless resource;** if not, the `hashicorp/awscc` provider (Cloud Control API, generated from CloudFormation's `AWS::MWAAServerless::Workflow`) manages it, still Terraform, and one more provider pinned in `versions.tf`. Checked in slice 1 |
| B. A script calling `aws mwaa-serverless create-workflow` / `update-workflow` after `apply` | Workflow edits without `plan` | The workflow exists outside Terraform, so `destroy` misses it (a `StopWorkflow` and delete step in the teardown) and its definition can drift from git |

Recommendation: A. Whether MWAA Serverless needs versioning on its source bucket (provisioned
MWAA does) is checked in slice 1; if it does, the bucket is the one exception to ADR 0012's
no-versioning rule, justified because it holds code from git, not data.

**The task image.**

| Option | For | Against |
|---|---|---|
| **A. `scripts/image_push.sh`**: `docker buildx build --platform linux/arm64`, tag with the git commit and `main`, push to an ECR repository Terraform creates (`force_delete`, keep the last 5 images) | Simple, shellcheck-able, builds natively on the owner's laptop | A step after `apply` (`apply`, image push, then runs); the README and teardown drill say so |
| B. Terraform builds and pushes (`terraform_data` with `local-exec`) | `apply` alone again | Terraform shelling out to Docker: not plan-able, needs Docker wherever Terraform runs |
| C. CodeBuild (or GitHub Actions) builds on push | The production answer | A CI system, out of scope for this phase |

Recommendation: A, with C named as the production path. For the showcase week the task
definitions pin the image **by digest** (passed to Terraform after the push), so a week's runs
provably used one build.

### D7. Logs, artifacts and alerting

**Logs.** Every log group is Terraform-owned with 14-day retention (as bronze's
`/lhs/glue/bronze`), so `destroy` takes them all:

- the workflows: `/lhs/airflow` (MWAA Serverless writes to a log group we name; if none is
  given it creates its own, which would outlive `destroy`);
- ECS tasks: `/lhs/ecs/sim`, `/lhs/ecs/dbt`, `/lhs/ecs/reconcile`;
- Glue: `/lhs/glue/bronze` (unchanged);
- dbt: `run_results.json` and `manifest.json` in `s3://lhs-<acct>-ops/dbt/` (D9, unchanged).

**Alerting.** Airflow's callbacks are ignored on Serverless, and `trigger_rule` too, so no
"on failure" task can run inside the workflow. Alerts come from outside it:

| Option | For | Against |
|---|---|---|
| **A. EventBridge rule → SNS email** on `MWAA Serverless Workflow Run Failed`, `Task Failed` and `Task Up For Retry` (source `aws.airflow-serverless`; slice 1: a task timeout arrives as `Task Failed`, and no timeout event types occur), **excluding** the `Workflow Run Failed` events with a null `workflowRunId` that each dropped schedule tick emits, **plus a freshness alarm:** `mark_done` logs the completed day and a metric filter on `/lhs/airflow` makes it a metric, and a CloudWatch alarm fires when no new day has completed for 30 hours (missing data treated as breaching) | Events are pushed by the service itself and delivered durably; the freshness alarm catches what events can't (a schedule that stopped firing, a run stuck in a loop of no-op skips, a run that never ends). Each failure is one email naming the workflow, run and task; the retry events are the raw material of the hiccup log | Two mechanisms; the owner confirms the SNS subscription email once, and the address goes in `terraform.tfvars`, never in git |
| B. CloudWatch metric filter on the workflow log group for task failures → alarm | One mechanism | Depends on log text; coarser |
| C. Slack webhook | Nicer to read | A secret and an external service |

Recommendation: A. The same SNS topic receives both. The emails are kept: they and the
EventBridge events (an archive on the default bus, 30-day retention, optional) are the source
for the week's hiccup log (slice 5).

**As built (slice 3): the email rule matches `Task Failed` only,** for `lhs_daily` and
`lhs_backfill`. A failed task's run also emits `Workflow Run Failed` (a second email for one
failure), each dropped tick emits one with a null run id, and retries aren't failures, so those
go only to the `/aws/events/lhs-airflow` log, which records every failure, retry and timeout
event for the hiccup log. A run that fails without a failed task is left to the freshness alarm.

### D8. Where maintenance runs in the schedule

Maintenance writes to the same tables as the daily chain, so it must never overlap it.

| Option | For | Against |
|---|---|---|
| **A. Inside `lhs_daily`, after `mark_done`, gated by D:** a gate task (code package) passes when D is a Sunday (`dbt_run.sh maintain`) or the first of the month (`lhs-bronze-maintenance`) and skips otherwise | Serial by construction (`max_active_runs: 1`), so no lock is needed; it runs for the day just completed, so catch-up covers missed Sundays | A failed maintenance doesn't stop the next day (it comes after `mark_done`), it only alerts |
| B. Maintenance before `mark_done` | A failed guard stops the line | With `trigger_rule` ignored, a skipped gate would skip `mark_done` on every non-maintenance day, so the gate can't sit on the main path; it would need to be folded into the commands |
| C. A separate weekly workflow | Separate history | Only `max_active_runs` per workflow, no pools: nothing stops it running between `bronze` and `dbt_day` of a daily run |

**Recommendation: A.**

- **Why after `mark_done` is acceptable:** maintenance never changes data (its guards check row
  counts and checksums), so the day's data is final before it runs, and reconciliation doesn't
  depend on it. A tripped guard is alerted and investigated, and the next day's data still
  flows. (The first draft of this doc had maintenance blocking the next day; Serverless's
  missing `trigger_rule` makes that layout impractical.)
- **Cadence:** `dbt_run.sh maintain` weekly (silver-gold D6). **`lhs-bronze-maintenance`
  monthly, as bronze D6 decided** (that decision is settled; the brief for this doc said weekly
  for both). Weekly would also be harmless: compaction has nothing to do in bronze, and a run
  costs about 400 DPU-seconds. Changing it means amending bronze D6, which is the owner's call.
  The showcase week contains one Sunday, and contains a first of the month only if it is
  scheduled across one; a bronze maintenance run can be started by hand during the week to show
  it.

## Terraform

All in `terraform/lakehouse` (disposable, ADR 0012), each change with the owner's OK. With the
recommendations:

- **Network** (new `network.tf`): a VPC with two public subnets in two availability zones, an
  internet gateway, a route table, an S3 gateway endpoint (free), and a security group for the
  ECS tasks (egress only). **No NAT gateway and no private subnets** (D1 B and D2 B need none).
  If the account's default VPC still exists it could be used instead, but a Terraform-owned VPC
  keeps the stack self-contained and goes with `destroy`.
- **ECR and ECS:** `aws_ecr_repository` `lhs-pipeline` (`force_delete`, lifecycle policy keeping
  the last 5 images), `aws_ecs_cluster` `lhs`, three `aws_ecs_task_definition`s (Fargate,
  ARM64, task roles per D3, image by digest), the execution role, three log groups.
- **Roles:** `lhs-airflow` (execution role of both workflows, D3) and `lhs-ecs-execution`; trust
  statements added to `lhs-simulator-writer`, `lhs-dbt`, `lhs-reconcile` for
  `ecs-tasks.amazonaws.com`. Policies written with `aws_iam_policy_document`, naming the task
  definitions, roles, jobs, log groups, topic and the `ops/airflow/` prefix; no `*` on data
  actions.
- **MWAA Serverless:** `lhs-<acct>-airflow` bucket from the same `local.zones` map
  (versioning only if slice 1 finds it required); `aws_s3_object`s for the YAML and the code
  zip (`archive_file`, as bronze); the `/lhs/airflow` log group; the two workflows
  (`lhs_daily` scheduled every 4 hours, `lhs_backfill` manual), as native resources or through
  the `awscc` provider (D6).
- **Alerting:** `aws_sns_topic` `lhs-pipeline-alerts` with an email subscription (address a
  variable; `example.tfvars` gets a placeholder); an `aws_cloudwatch_event_rule` and target for
  the failure events; the freshness `aws_cloudwatch_metric_alarm`.
- **Outputs:** the ECR repository URL, the cluster and task definition names, the workflow ARNs.
- A rebuild becomes: `apply`, `scripts/image_push.sh`, `apply` again with the image digest,
  start `lhs_backfill` (`aws mwaa-serverless start-workflow-run` with `scale` and `as_of`), then
  set `daily_schedule` (for example `"0 */4 * * *"`) in `terraform.tfvars` and `apply`.
- **Fallback (D1 A):** private subnets, a NAT gateway, the `aws_mwaa_environment`, its
  pre-created log groups and a versioned DAG bucket replace the workflows; the S3 gateway
  endpoint stays.

## Cost

Prices for `us-west-2`. MWAA and MWAA Serverless are from AWS's public price list, read
2026-11-16. Fargate (ARM64 about $0.0324 per vCPU-hour and $0.0036 per GB-hour), Glue (taken
as $0.44 per DPU-hour, an upper bound), Athena ($5/TB, 10 MB minimum per query), S3 and
CloudWatch figures are from AWS's published rates as remembered and are checked in slice 1.
Everything is an estimate until slice 5 replaces it with the bill.

**The showcase week, D1 B (recommended):**

| Item | Basis | Per day | Left up for a week |
|---|---|---|---|
| MWAA Serverless, the day's chain | ~16 task-minutes (Airflow tasks bill while they wait on ECS and Glue) at $0.088/hour | $0.024 | $0.17 |
| MWAA Serverless, no-op runs | 5 skipped runs a day × 1-minute minimum | $0.007 | $0.05 |
| ECS Fargate | ~11 task-minutes at 1 vCPU/4 GB ARM64 (~$0.047/hour) | $0.009 | $0.06 |
| Glue `lhs-bronze-day` | ~240 DPU-seconds | $0.03 | $0.21 |
| Athena (dbt day, reconcile) | ~180 queries, most at the 10 MB minimum, plus gold rebuilds and truth reads, ~3-4 GB | $0.02 | $0.14 |
| Weekly maintenance | `dbt_run.sh maintain` (Athena, ~4 min) | | $0.02 |
| S3 storage and requests | ~1.5 GB across buckets, small daily request counts | $0.005 | $0.04 |
| CloudWatch Logs, metric, alarm | a few MB a day; one custom metric, one alarm | $0.01 | $0.10 |
| ECR | ~1 GB image at $0.10/GB-month | | $0.03 |
| EventBridge, SNS, ECS cluster, VPC, S3 gateway endpoint | free at these volumes | $0 | $0 |
| **Running total** | | **about $0.11** | **about $0.80** |
| One-time start-up | scale 0.1 backfill: Glue ~2,100 DPU-seconds (~$0.26), Athena full refresh (~$0.05), ~19k S3 PUTs (~$0.10), Fargate | | **about $0.50** |
| **The week, start-up included** | | | **about $1.30** |

**The same week on D1 A (fallback), for comparison:**

| Item | Price | Left up for a week |
|---|---|---|
| MWAA `mw1.micro` | $0.29/hour | $48.70 |
| NAT gateway (one) | about $0.045/hour + data | about $7.60 |
| Everything else (as above, minus Serverless) | | about $1.10 |
| **The week** | | **about $57** |

- **What the owner can quote:** "the whole lakehouse (simulated source, Spark ingestion to
  Iceberg, dbt silver and gold on Athena, reconciliation against an answer key, and a managed
  Airflow scheduler) ran unattended for a week for about a dollar and a half, because nothing in
  it bills while idle. The same stack on an always-on managed Airflow costs about $57 a week, and
  over 90% of that is the scheduler." Slice 5 replaces these estimates with the bill's figures
  before anything is published.
- **The budget:** with D1 B the week is a few percent of the $25 budget, and the stack could stay
  up all month for a few dollars. With D1 A the week alone is over twice the budget: about $75 for
  that month would be needed (a `terraform/org` change, the owner's call).
- **Cost Explorer lags about a day**, and daily granularity is enough here. The member account
  holds only this project, so filtering by linked account isolates it without activating cost
  allocation tags (that would be a management-account change).

**As measured (slice 5, the showcase week).** Cost Explorer, member account, daily, by
service, `RECORD_TYPE = Usage`, so gross: the account's promotional credits net every service to
$0 (November to 11-24: $16.25 usage, $16.25 credits). Per day is the mean of 11-18 to 11-23, the
complete days; the week is 11-18 to 11-24, the days the seven markers were written (11-24 still
partial when read on 11-24 22:44 UTC).

| Item | Estimated per day | Measured per day | Measured, the week | Why it differs |
|---|---|---|---|---|
| S3 | $0.005 | $0.404 | $2.83 | About 77,000 Tier-1 requests ($0.38) and 45,000 Tier-2 a day, nearly the same every day. **`reconcile`'s Athena reads of the truth tables** (found after the week with S3 access logs): partition projection on `dt` from 2020-01-01 to NOW makes every full-history truth query LIST each projected day of the table, empty or not, about 2,520 a table; the truth tests read the eight tables about 33 times in all, so ~83,000 LISTs in two minutes. It grows with the days simulated, not the scale, which is why the estimate missed it. 11-21's failed run didn't reach `reconcile`, so S3 didn't move that day |
| MWAA Serverless | $0.031 | $0.032 | $0.22 | As estimated; $0.036-0.038 on 11-21 (the extra run) and 11-23 (`dbt_maintain`) |
| Glue | $0.03 | $0.020 | $0.14 | Under the $0.44/DPU-hour upper bound; $0.033 on 11-21 (two bronze runs) |
| Athena | $0.02 | $0.015 | $0.10 | $0.019 on 11-23, so weekly maintenance is about $0.005 of Athena |
| Cost Explorer API | | | $0.07 | The check-ins themselves, $0.01 per request |
| ECS Fargate | $0.009 | $0.0025 | $0.017 | Shorter tasks than estimated |
| ECR | $0.001 | $0.001 | $0.006 | As estimated |
| VPC | $0 | $0.0008 | $0.005 | The tasks' public IPv4 addresses, not in the estimate |
| CloudWatch | $0.01 | $0 | $0 | Within the free tier; not listed by Cost Explorer |
| **Total** | **about $0.11** | **about $0.48** | **$3.38** | S3 alone; everything else is about $0.07 a day, under the estimate |

What the owner can quote, as measured: the lakehouse ran unattended for a week for about $3.40
gross (14% of the budget), and everything that does the work (Airflow, Glue, Athena, Fargate)
came to about $0.07 a day; the other $0.40 is S3 LIST requests from reconciliation's partition
projection over six years of daily truth partitions, a design cost with known fixes.

## Build slices

Every AWS slice starts from a destroyed stack: `apply` (with the owner's OK), the scale 0.1
upload and the bronze and dbt backfills, as before.

| Slice | Scope | Done when |
|---|---|---|
| 1 | **The MWAA Serverless gate.** Minimal Terraform: `lhs-airflow`, the Airflow bucket, the log group, the ECS cluster and one throwaway task definition (a public base image running `echo`), and a test workflow; the Terraform resource for workflows settled (native or `awscc`) | Each of these is shown on real runs, and recorded: (1) a Python task in the code package reads and writes `ops/airflow/` and publishes a CloudWatch metric; (2) its XCom value reaches an `EcsRunTaskOperator`'s command through `ti.xcom_pull` templating; (3) raising the skip exception skips every downstream task and the run ends as succeeded; (4) with `max_active_runs: 1` a second started run waits until the first ends; (5) `retries` and `retry_delay` are honoured, and whether `reattach` is passed through; (6) `GlueJobOperator` starts `lhs-bronze-day` for a given date and waits, with only the D3 Glue permissions; (7) the ECS task runs with its own task role, not `lhs-airflow`'s; (8) the failure, retry and timeout events reach an EventBridge rule; (9) logs land in `/lhs/airflow`; (10) the YAML also loads in local Airflow through `dag-factory`. **If 1-4 or 6-7 can't be made to work, D1 falls back to A:** the slice records why, this doc's D1, D4, D5, D7, Terraform and Cost switch to their A forms, and the owner is asked about the budget before slice 3 |
| 2 | The task image and ECS steps, run by hand: `Dockerfile`, `scripts/image_push.sh`, the VPC, ECR, the three task definitions, execution role, ECS trust on the three step roles; the `sim_run.sh` profile fix (D3) | `plan` empty after apply; shellcheck passes; `aws ecs run-task` runs `sim_run.sh day D`, `dbt_run.sh day D` and `dbt_run.sh reconcile` for the day after a scale 0.1 backfill, each as its own task role, and the silver and gold fingerprints equal those of the same day run from the laptop; under the `lhs-dbt` task definition `dbt_run.sh reconcile` is denied on `lhs_truth`; IAM simulation: the execution role can pull the image and write logs, nothing else; `sim_run.sh` still works locally with no `AWS_PROFILE` set; task CPU, memory and duration recorded |
| 3 | The workflows: `airflow/` uv project, `lhs_daily` and `lhs_backfill` YAML, the code package, pytest; deployed by Terraform; EventBridge, SNS and the freshness alarm | pytest passes with no network; `plan` empty after apply; IAM simulation: `lhs-airflow` can run the three task definitions, pass only the three step roles, start and read the three Glue jobs, read and write only `ops/airflow/` in ops, and can't read any data bucket, the catalog or Athena; `lhs_backfill` from an empty stack ends with `reconcile` passing and `done/<as_of>`; **catch-up:** with `done/` three days behind yesterday, successive runs process the three days in order, one per run, and `reconcile` passes in each; **stop the line:** a deliberately failing `dbt_day` leaves no marker, the next run retries the same day, and one alert email arrives per failure; **no-op:** a run with nothing to do skips after `resolve_day`; a Sunday in the caught-up range runs `dbt_run.sh maintain`; the same YAML runs green in local Airflow, and UI screenshots are taken for the posts |
| 4 | Teardown drill with Airflow, README and runbook updates | `destroy` leaves no workflows, ECS cluster, ECR repository, VPC, Airflow bucket, `/lhs/*` log groups, EventBridge rule, alarm or SNS topic in the account; `apply`, `image_push.sh`, `lhs_backfill` and catch-up give the same silver and gold fingerprints (excluding bronze's per-load lineage) as slice 3's end state; the README describes starting, watching and stopping the showcase |
| 5 | **The week-long unattended run:** a backfill to the day before launch, `lhs_daily` set to `Scheduled`, then hands off for 7 days; the hiccup log `docs/showcase-week.md` | **7 consecutive daily runs completed with no manual action** (7 new `done/` markers, one per calendar day); `reconcile` passed every day, or each failure is explained in the hiccup log with its cause and fix; the **actual cost per day comes from Cost Explorer or the bill** (member account, daily, by service), not from estimates, and the Cost section gains an "as measured" table; the hiccup log lists every retry, failure, alert and manual look (from the EventBridge events and alert emails), with times, causes and whether it healed by itself; the week's total is within the $25 monthly budget (if D1 fell back to A, the budget change was agreed first); the stack is destroyed at the end (or kept up, by the owner's choice, with the daily cost known) |

## As built: slice 1 (2026-11-16)

**Verdict: the gate passes. D1 B (MWAA Serverless) stands; no fallback to MWAA.** Every check
was run on real runs in `us-west-2` from a freshly applied stack (scale 0.1 backfill to
2026-11-01, landing day 2026-11-02, `lhs-bronze-backfill`). Two checks pass with a different
mechanism or behaviour from the one the design assumed (1 and 4), and both change slice 3's
details, not its design. Three applies, each with the owner's OK: the stack (96 added), the
metric fix and the scheduled test (4 added, 5 changed, 1 destroyed: a code zip replaced), and
`glue:GetJob` (1 changed); `plan` empty after each.

**What was built** (`terraform/lakehouse/airflow.tf`, `network.tf`; `airflow/gate/`):

- **Workflows are `awscc_mwaaserverless_workflow`** from `hashicorp/awscc ~> 1.110` (lock file
  committed). `hashicorp/aws` 6.73, the latest release on 2026-11-16, has only
  `aws_mwaa_environment`; awscc's resource is generated from `AWS::MWAAServerless::Workflow`.
  Cloud Control has no `default_tags` (the tags are set on the resource) and no
  `allowed_account_ids` guard (same `lhs-showcase-admin` profile as the aws provider, so the
  risk is low).
- **No bucket versioning** (D6's open question; ADR 0012 needs no exception). MWAA Serverless
  snapshots the definition and the code package when a workflow is created or updated, and
  never reads S3 again. The YAML and the zip are uploaded under keys that carry their content
  hash (`gate/workflows/<name>-<md5>.yaml`, `gate/code/gate-<md5>.zip`), so a change gives a
  new key and Terraform updates the workflow; an unchanged file leaves `plan` empty.
- **The airflow bucket** is a fifth entry in `local.zones` (unversioned, force-destroyed, TLS
  only). The YAML is a Terraform template (`*.yaml.tftpl`: bucket, cluster, subnets, security
  group, log group); `terraform output gate_workflow_yaml` gives the rendered copies for local
  Airflow.
- **`lhs-airflow`**: trusted by `airflow-serverless.amazonaws.com` with `aws:SourceAccount` and
  `aws:SourceArn` `arn:aws:airflow-serverless:us-west-2:<acct>:workflow/*` (workflow creation
  validated it). Policy: its log group; read the airflow bucket; list/read/write/delete under
  `ops/airflow/` only; `ecs:RunTask` on the gate family with an `ecs:cluster` condition,
  `DescribeTasks`/`StopTask` on the cluster's tasks, `ListTasks` (cluster condition);
  `iam:PassRole` on the task and execution roles with `iam:PassedToService`;
  `logs:GetLogEvents` on the ECS log group; Glue `GetJob`, `StartJobRun`, `GetJobRun`,
  `GetJobRuns`, `BatchStopJobRun` on the three bronze jobs. Nothing on data buckets, the
  catalog or Athena. The ECS calls were read from the Amazon provider 9.38 source (run_task,
  describe_tasks, list_tasks for reattach, stop_task, get_log_events).
- **ECS:** cluster `lhs` (Container Insights off), `lhs-ecs-execution` (task log writes; slice 2
  adds ECR pull), a throwaway task role `lhs-gate-task` with no permissions, task definition
  `lhs-gate` (Fargate ARM64, 0.25 vCPU/0.5 GB, `public.ecr.aws/aws-cli/aws-cli:latest`
  unpinned since it is throwaway, entry point `sh -c`), log group `/lhs/ecs/gate`. Creating the
  cluster created ECS's service-linked role, which didn't exist in the account.
- **Network** as the Terraform section says: VPC `10.42.0.0/16`, public subnets in 2a and 2b,
  internet gateway, S3 gateway endpoint, an egress-only security group; tasks get a public IP.
  The account's default VPC still exists (checked), unused.
- **EventBridge:** rule `lhs-airflow-failures` (source `aws.airflow-serverless`; run failed and
  timeout, task failed, up for retry and timeout) to the log group `/aws/events/lhs-airflow`
  through a CloudWatch Logs resource policy (EventBridge's log target wants `/aws/events/`).
  Slice 3 adds the SNS topic and email.
- **Five gate workflows**, one per group of checks, all `max_active_runs: 1`:
  `lhs_gate_chain` (resolve → ECS echo → `lhs-bronze-day`), `lhs_gate_skip`, `lhs_gate_queue`,
  `lhs_gate_fail` (a task that always fails, a task that overruns its timeout) and
  `lhs_gate_sched` (scheduled, below). The gate's `resolve` writes its `done/` marker at the
  start of the run, which is fine for a gate; **slice 3's `mark_done` must run after
  `reconcile`** (ADR 0023), so that part isn't copied.

**The checks:**

| # | Check | Result | Evidence |
|---|---|---|---|
| 1 | A code-package task reads and writes `ops/airflow/` and publishes a metric | **Pass, with a different metric path** | `resolve` listed `ops/airflow/gate/done/`, wrote `done/2026-11-02` and read it back. **`cloudwatch:PutMetricData` from the task hangs until the task times out** (3 attempts, 300 s each): the runtime reaches CloudWatch *Logs*, not the metrics endpoint. Instead the task prints `lhs_gate_done day=D`, and a log metric filter on `/lhs/airflow` (`{ $.event = "lhs_gate_done *" }`) publishes `lhs/pipeline GateDaysDone` (data point seen at 23:35 UTC). `PutMetricData` was removed from `lhs-airflow` |
| 2 | Its XCom value reaches an `EcsRunTaskOperator` command through `ti.xcom_pull` | Pass | Rendered overrides in the task log: `echo day=2026-11-02; aws sts get-caller-identity`; the container printed `day=2026-11-02`. The same value reached Glue's `--landing-date` |
| 3 | The skip exception skips every downstream task; the run succeeds | Pass | `lhs_gate_skip`: `resolve` ended `final_state: skipped`; `echo` and `report` got no task instances and no ECS task started in the cluster; run `SUCCESS`. The API reports the skipped task's status as `NONE`, not `SKIPPED` |
| 4 | With `max_active_runs: 1` a second started run waits until the first ends | **Pass in substance, not as worded: a second run is refused, not queued** | Manual: a second `start-workflow-run` while one was running failed at once with `ServiceQuotaExceededException: Max concurrent workflow runs per workflow` (the account quota is 20, so this is `max_active_runs`). Scheduled (`lhs_gate_sched`, every 5 minutes, runs of 7 minutes): ticks that fire during a run are **dropped**, each emitting `Workflow Run Failed` with `workflowRunId: null`; the next tick after the run ends starts a run. The tick 2 minutes after a run ended was also refused (the run's slot is released late). Never two runs at once, which is what D4 and D5 need. `start_date` and `end_date` are both ignored (see findings) |
| 5 | `retries` and `retry_delay` honoured; `reattach` passed through | Pass | `retries: 2` gave exactly 3 attempts. With `retry_delay` 45 s the attempts started 98 s and 102 s apart: the delay is a minimum, and each attempt also pays about 50 s of worker start-up. `reattach: true` reached the operator ("Try to find run with startedBy=…", "No active previously launched task found to reattach") |
| 6 | `GlueJobOperator` starts `lhs-bronze-day` for a date and waits, with only the D3 Glue permissions | **Pass with one more permission: `glue:GetJob`** | First run: all 4 attempts denied `glue:GetJob` ("Checking if job already exists"): **Serverless's operator build calls GetJob before starting, unlike the public 9.38 source.** With GetJob added: run `jr_ce3a…` started with `--landing-date 2026-11-02`, polled every 6 s, `SUCCEEDED` after 130 s; no UpdateJob or any other Glue call |
| 7 | The ECS task runs with its own task role | Pass | In the container: `sts get-caller-identity` → `assumed-role/lhs-gate-task/<task id>`; `lhs-airflow` only passed it |
| 8 | Failure, retry and timeout events reach an EventBridge rule | Pass, **no "Timeout" event types seen** | Delivered to the log target 40-70 s after the fact: `Task Up For Retry`, `Task Failed`, `Workflow Run Failed`. **A task killed by `execution_timeout` (`AirflowTaskTimeout`, exactly at 30 s) arrives as `Task Failed`, not `Task Timeout`.** `Workflow Run Timeout` can't be produced (`dagrun_timeout` is ignored). Events carry account, workflow ARN and id, run id, task id and instance id, and status; no error text |
| 9 | Logs land in `/lhs/airflow` | Pass | One stream per task attempt: `workflow_id=<name>-<suffix>/run_id=<run>/task_id=<task>/attempt=<n>.log`, structured JSON lines; nothing under `/aws/mwaa-serverless/` |
| 10 | The YAML loads in local Airflow through `dag-factory` | Pass (loading) | Docker isn't installed on the laptop, so "local Airflow" was a Python 3.12 environment with the Serverless runtime's versions (Airflow 3.0.6, `dag-factory` 1.0.0, Amazon provider 9.38.0). All five rendered YAMLs load through `load_yaml_dags` and list in `airflow dags list` with no import errors, with the same retries, delays, timeouts, dependencies and `max_active_runs`. Two notes: the DAGs folder must be on `PYTHONPATH` locally (Serverless puts it on the import path itself), and `airflow dags test` failed inside Airflow's in-process API client (HTTP 422), most likely from this unconstrained install (Airflow 3.0.6's constraints file pins an older Amazon provider, so the versions were installed without it); slice 3 runs the YAML in Docker Airflow |

**Findings against the docs and the design:**

- **Python tasks can't publish metrics** (check 1). AWS says they "can reach Amazon S3, Amazon
  ECR, and Amazon CloudWatch"; in practice that is CloudWatch Logs. D7's freshness metric
  therefore comes from a log metric filter on `mark_done`'s line, not from `PutMetricData`
  (no VPC endpoint, nothing that bills hourly). D3's `cloudwatch:PutMetricData` is dropped.
- **`glue:GetJob` is required** (check 6), answering D3's open question. Still no
  `UpdateJob`: the operator only checks the job exists.
- **`max_active_runs` refuses rather than queues** (check 4). For `lhs_daily` every 4 hours this
  is harmless (a run lasts minutes; if one ever overran, the dropped tick is retried 4 hours
  later by D4's watermark). Two consequences for slice 3: **D4's optional self-trigger can't
  queue** (a run starting the next one would be refused while it is still running), and **each
  dropped tick emits `Workflow Run Failed` with `workflowRunId: null`**, so slice 3's alert
  rule must exclude those (the pattern is designed and tested there) or each becomes an alert
  email.
- **`start_date` is validated ("must be in the future") but not honoured:** `lhs_gate_sched`,
  with `start_date` 00:30 UTC, ran its first scheduled run at 23:36, a minute after creation.
  So `lhs_daily` must stay `Disabled`/unscheduled until it should start, as D4 already says.
- **`end_date` is not honoured either:** with `end_date` 01:15 UTC the scheduler still ticked at
  01:16 and 01:21 (both dropped, a run being active or just ended) and started a run at 01:26.
  A schedule stops only when the workflow is unscheduled or deleted; `lhs_gate_sched` was removed
  by Terraform after the check.
- **A workflow with an active run can't be deleted:** the first destroy of `lhs_gate_sched`
  failed (`GeneralServiceException`: delete only after related runs have completed or stopped).
  Teardown must stop running runs first (`stop-workflow-run`), or unschedule and wait.
- **The schedule fires about a minute after the cron time** (`*/5` fired at :01 and :06).
- **Use cron, not `rate()`, in `schedule`:** Serverless accepts both, but local Airflow reads
  `rate(5 minutes)` as a cron string; cron keeps the YAML portable (check 10).
- **Run timings:** a workflow run takes about a minute to start its first task, and each later
  task 35-50 s from its upstream finishing to running (worker start-up). The gate chain (3 short tasks
  plus a 2-minute Glue job) took 6 minutes. Fargate start-up for the echo task was about 60 s.
  Cost: each task bills at least a minute, so the daily chain's task-minutes are close to the
  Cost section's estimate.
- **On-demand runs get `run_id` `scheduled__<today>T00:00:00+00:00`** and logical date today
  at midnight, so `{{ ds }}` is the trigger day for manual runs too; D4 doesn't use it.
- **Task timeout:** `execution_timeout` is exact (30.0 s), and Airflow's `AirflowTaskTimeout`
  ends the task as failed.
- **Pre-installed in the runtime** (from the user guide, matching what ran): Airflow 3.0.6,
  Amazon provider 9.38.0, `dag-factory` 1.0.0, boto3 1.43.1; workers are x86_64, 1 vCPU and 3 GB.

**Left for later slices:** the gate workflows, task definition and task role are throwaway and
are replaced in slices 2 and 3; slice 3's alert rule excludes the null-run-id failures; the
`/aws/events/lhs-airflow` log target stays beside SNS as the raw material for the hiccup log.

## As built: slice 2 (2026-11-16)

**Every done-when check passes on real runs.** The slice started from slice 1's stack (still
deployed: scale 0.1 backfill to 2026-11-01, landing and bronze at 2026-11-02, no silver or gold
built yet). Two applies, each with the owner's OK: the repository, log groups, trust and policy
changes (5 added, 5 changed), then the three task definitions once the image existed (3 added);
`plan` empty after the second. Docker wasn't installed (slice 1 finding); the owner installed
OrbStack (Docker 29.8, buildx 0.37).

**What was built:**

- **`Dockerfile`** (repo root), two stages on `python:3.13-slim-trixie`: `build` has gcc and
  syncs `simulator/` and `dbt/` with `uv sync --frozen --no-dev` (dependencies first, then the
  code, so a code change doesn't rebuild the environments); the final stage has the AWS CLI v2
  (2.40.0, the laptop's version, from AWS's zip), uv 0.13.6 (the version that wrote the
  lockfiles), and the repo with its two `.venv`s copied from `build`. **Two stages because
  dbt-athena's `mmh3` 4.1.0 has no ARM64 wheel for Python 3.13** and builds from source; the
  compiler stays out of the final image. The image runs as uid 1000, with `UV_NO_SYNC=1` and
  `UV_OFFLINE=1` (so `uv run` uses the baked environments and can't download), and
  `DBT_SEND_ANONYMOUS_USAGE_STATS=false` (a task calls nothing but the pipeline's own services).
  No entry point: the run passes the script and its arguments. Checked offline
  (`docker run --network none`): `aws`, `sim` and `dbt` all start. Size 1.4 GB (simulator venv
  436 MB: polars, pyarrow, numpy; AWS CLI 266 MB; dbt venv 145 MB); ECR pulls took 9-12 s.
- **`scripts/image_push.sh`**: builds from `git archive <commit>` (default HEAD), so the context
  is exactly the committed tree, never local `output/`, `truth/` or `.venv/`, and the
  `org.opencontainers.image.revision` label tells the whole truth; uncommitted changes get a
  warning and are not in the image (**so code must be committed before a push**: this slice was
  committed in two parts for that reason). `buildx --platform linux/arm64`, provenance and SBOM
  off (no extra untagged manifests against the keep-5 rule), tags the 12-character commit and
  `main`, pushes, reads the digest back from ECR, and writes it to
  `terraform/lakehouse/image.auto.tfvars` (gitignored like every `*.tfvars`). shellcheck clean.
- **How the digest reaches Terraform:** variable `pipeline_image_digest` (default null,
  validated `sha256:<64 hex>`), set by that file, so `plan` shows a new image as a task
  definition change and an applied stack has an empty `plan`. While it is null there are no task
  definitions, so a rebuild's first `apply` creates the repository to push to. After a
  `destroy` the file still names the old digest: the first `apply` then creates task definitions
  pointing at a missing image, harmless until a task runs, and the push rewrites the file
  (slice 4's drill should check this, or delete the file).
- **Terraform** (`pipeline.tf`): ECR `lhs-pipeline` (mutable tags, since `main` moves; runs pin
  the digest; scan on push; `force_delete`; lifecycle keeps the last 5 images); log groups
  `/lhs/ecs/{sim,dbt,reconcile}` (14 days); task definitions `lhs-sim`, `lhs-dbt`,
  `lhs-reconcile` (Fargate, ARM64, image `repo@digest`, container `pipeline`, `AWS_REGION` set,
  awslogs to the step's group with stream prefix = step), task roles `lhs-simulator-writer`,
  `lhs-dbt`, `lhs-reconcile`, execution role `lhs-ecs-execution`. `lhs-ecs-execution` gained
  ECR pull on the repository (`GetAuthorizationToken`, which takes no resource, on `*`) and log
  writes on the three groups. `lhs-airflow`'s `RunTask`, `PassRole` and `GetLogEvents`
  statements now also name the three families (by name, so the policy doesn't depend on the task
  definitions existing), the three step roles and the three log groups. Outputs: the repository
  URL, the task definitions, and the subnets and security group for `run-task`.
- **Trust** (`iam.tf`): `step_role_trust` = the Identity Center statement plus
  `ecs-tasks.amazonaws.com` with `aws:SourceAccount` and `aws:SourceArn`
  `arn:aws:ecs:us-west-2:<acct>:*`. **This answers D3's open question:** ECS supports
  `aws:SourceArn` for task roles, but not naming a cluster, so the account's ECS resources is
  the narrowest form (ECS developer guide, task IAM role). The CLI profiles kept working (the
  laptop runs below used them).
- **`sim_run.sh`**: the `lhs-simulator` default applies only when none of `AWS_PROFILE`,
  `AWS_ACCESS_KEY_ID`, `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`,
  `AWS_CONTAINER_CREDENTIALS_FULL_URI` or `AWS_WEB_IDENTITY_TOKEN_FILE` is set (recorded in the
  S3 landing doc).
- The slice 1 gate pieces (`lhs-gate`, `lhs-gate-task`, `/lhs/ecs/gate`, the gate workflows)
  are untouched; slice 3 replaces them.

**The checks** (tasks started with `aws ecs run-task` as `lhs-showcase-admin`, public subnets,
public IP; the day after the landing state was 2026-11-03):

| Check | Result | Evidence |
|---|---|---|
| `plan` empty after apply | Pass | After apply 2: "No changes" |
| shellcheck | Pass | `shellcheck scripts/*.sh` clean |
| Each step as its own task role | Pass | `aws sts get-caller-identity` under each task definition: `assumed-role/lhs-simulator-writer/<task>`, `assumed-role/lhs-dbt/<task>`, `assumed-role/lhs-reconcile/<task>` |
| `sim_run.sh day 2026-11-03` on ECS | Pass | Exit 0; pulled state from S3, wrote landing and truth for 2026-11-03 (1,922 transactions), pushed state. Bronze `lhs-bronze-day` for 2026-11-03 then ran in Glue (started by hand, 97 s) |
| `dbt_run.sh day 2026-11-03` on ECS | Pass | Prod first built by `dbt_run.sh backfill 2026-11-02` on ECS (PASS=156); then `day 2026-11-03` PASS=156, artifacts in `ops/dbt/2026-11-03/` |
| `dbt_run.sh reconcile` on ECS | Pass | `lhs-reconcile` task: PASS=20, "reconcile: 20 truth tests passed" |
| Fingerprints equal the laptop's | Pass | The laptop ran the same commands on the `dev` target (`AWS_PROFILE=lhs-dbt DBT_TARGET=dev dbt_run.sh backfill 2026-11-02`, then `day 2026-11-03`) from the same bronze. `fingerprint_all` on prod and dev: all 25 silver and gold tables equal in rows and checksum, with nothing excluded (e.g. `transactions_versions` 1,632,786 rows, `fct_transactions` 817,503) |
| `reconcile` under the `lhs-dbt` task definition is denied on `lhs_truth` | Pass | Exit 1, ERROR=20: `assumed-role/lhs-dbt/<task> is not authorized to perform: glue:GetTable on resource: ...:database/lhs_truth` |
| IAM simulation: the execution role pulls and logs, nothing else | Pass | `simulate-principal-policy` on `lhs-ecs-execution`: allowed `ecr:BatchGetImage`, `GetDownloadUrlForLayer`, `BatchCheckLayerAvailability` on `lhs-pipeline`, `ecr:GetAuthorizationToken`, `logs:CreateLogStream`/`PutLogEvents` on the four `/lhs/ecs/*` groups; implicitly denied: push or delete in ECR, pull from another repository, other log groups, reading logs, creating log groups, every data bucket, the catalog, Athena, `sts:AssumeRole`, `iam:PassRole`, `ecs:RunTask`, Secrets Manager, SSM, KMS. One role policy, no managed policies |
| `sim_run.sh` still works locally with no `AWS_PROFILE` | Pass | `env -u AWS_PROFILE scripts/sim_run.sh day 2026-11-04` from the laptop: exit 0 in 16 s, through the default `lhs-simulator` profile, starting from the state the ECS run had pushed |

**Task sizes and durations** (all at 1 vCPU / 4 GB; peak memory from the task's cgroup
`memory.peak`, CPU from the shell's `times`, printed after the script by a wrapper around the
same command):

| Run | Start-up (created to running; of which image pull) | Container run | Peak memory | CPU (user + sys) |
|---|---|---|---|---|
| `sim_run.sh day 2026-11-03` | 26 s (10 s) | 44 s | 108 MB | 14.6 s |
| `dbt_run.sh backfill 2026-11-02` | 40 s (10 s) | 2 min 52 s | 530 MB | 31.7 s |
| `dbt_run.sh day 2026-11-03` | 33 s (11 s) | 3 min 28 s | 533 MB | 57.2 s |
| `dbt_run.sh reconcile` | 33 s (9 s) | 1 min 40 s | 388 MB | 13.9 s |

The laptop took about as long (dev `day` 3 min 16 s, `backfill` 2 min 57 s): the time is
Athena's, not the task's. **The tasks are oversized:** no step used more than 0.6 GB or about
a quarter of its vCPU. 0.5 vCPU / 1 GB, a valid Fargate size, fits all three with room
(the backfill overrides at run time if a larger scale needs more); slice 3 sets it when it
changes the task definitions anyway, and checks the durations don't grow. Day chain on ECS:
about 7.5 task-minutes including start-up (sim, dbt day, reconcile), plus Glue.

**Findings:**

- **ARM64 wheels:** `mmh3` (via dbt-athena) builds from source on ARM64 Python 3.13, hence
  the build stage. A future dependency without a wheel shows up the same way, as a build failure.
- **IAM simulation needs the region in its context:** without
  `aws:RequestedRegion=us-west-2`, `simulate-principal-policy` reports `explicitDeny` for every
  action, from the organization's region SCP. Slice 3's simulation of `lhs-airflow` passes the
  same context entry.
- **Fargate start-up was 26-40 s**, the low end of D2's 30-60 s estimate, with the 1.4 GB image
  pulling in 9-12 s; the image size isn't worth optimizing yet.
- **ECS and laptop runs interleave cleanly:** state pushed by the ECS `sim_run.sh` was picked up
  by the laptop's next day, as ADR 0011's state-in-S3 design intends.
- dbt `run_results.json` paths use the run's UTC date for `backfill` and `reconcile`
  (`ops/dbt/2026-11-17/...` for runs at 03:35 UTC on the 17th), as D9 specifies.

**State left behind:** landing and truth at 2026-11-04 (the local check's day), bronze, silver
and gold (prod) at 2026-11-03, the `_dev` databases at 2026-11-03 (the laptop reference). The
stack is still deployed.

## As built: slice 3 (2026-11-17)

**Every done-when check passes on real runs**, with one partial: at 0.5 vCPU the day steps run
a little slower than slice 2 at 1 vCPU (below). The slice started from a destroyed stack (the
owner approved the destroy: 105 resources). Three applies, each with the owner's OK: the fresh
stack with `lhs_daily` on `*/10 * * * *` for testing (117 added); the gate removal and
unscheduling (1 added, 6 changed, 14 destroyed), whose workflow update failed (finding below);
and the fix (1 changed). `plan` was empty after the third.

**What was built:**

- **`airflow/`, a uv project** pinned to the Serverless runtime (Python 3.12, Airflow 3.0.6,
  Amazon provider 9.38.0, dag-factory 1.0.0, boto3 1.43.1, all dev-only: the code package
  depends on nothing that isn't pre-installed).
  - `workflows/lhs_daily.yaml.tftpl` and `lhs_backfill.yaml.tftpl`: dag-factory YAML as
    Terraform templates (`${...}` is Terraform, `{{ ... }}` is Airflow Jinja). The graphs are
    D4's and D8's; retries, delays and timeouts are D5's table. ECS tasks reattach, use container
    `pipeline` and log to their step's group; Glue tasks stop the job run if killed. The backfill's
    `sim_backfill` overrides the task size to 2 vCPU / 4 GB.
  - `src/lhs_airflow/tasks.py`: `resolve_day`, `mark_done`, `maintenance_due`, `start_backfill`,
    `finish_backfill`, with S3 through boto3. `start_backfill` checks its parameters (as_of
    defaults to yesterday and can't be later; scale must be a positive number) before setting
    `backfill-running`; `finish_backfill` deletes the old history's `done/` markers, writes
    `done/<as_of>`, then removes `backfill-running`. `mark_done` and `finish_backfill` print
    `lhs_day_done day=<D>`, the line the metric filter counts.
  - `tests/` (37 tests, no network, about 3 s): the tasks' rules against a botocore `Stubber`
    with a fixed today; the templates render with the same variables Terraform passes (parsed
    from `workflows.tf`), stay under 50 KB and load through dag-factory; the edges, D5's table,
    task definitions, Glue jobs, commands and log groups match the design; `DONE_EVENT` matches
    the metric filter's pattern.
  - `local/`: `run.sh` renders the YAML from `terraform output workflow_yaml`, exports
    short-lived credentials into `.aws.env` (gitignored, mode 600) and starts
    `apache/airflow:3.0.6-python3.12` with the Serverless package versions, in `standalone` mode
    on `127.0.0.1:8080`.
- **Terraform** (`workflows.tf`): the code zip and both YAMLs under content-hashed keys, the two
  `awscc_mwaaserverless_workflow`s (role `lhs-airflow`, logs to `/lhs/airflow`, `trigger_mode`
  set explicitly); SNS topic `lhs-pipeline-alerts` (unencrypted: EventBridge can't publish to a
  topic under the AWS-managed key, and the messages carry no data) with an email subscription to
  `var.alert_email` and a topic policy naming the rule and the alarm as sources; EventBridge rule
  `lhs-airflow-alerts` (`Task Failed`, `workflowId` prefixed `lhs_daily-` or `lhs_backfill-`)
  with an input transformer that names the task, workflow, run and time and says what happens
  next; metric filter `lhs-days-done` (`lhs/pipeline DaysDone`) and alarm
  `lhs-pipeline-freshness` (Sum per hour, 30 of 30 hours below 1, missing data breaching,
  actions enabled only while `daily_schedule` is set). New variables `alert_email` (required;
  placeholder in `example.tfvars`) and `daily_schedule` (default null, validated as 5 cron
  fields). The three task definitions went to 0.5 vCPU / 1 GB (`pipeline.tf`).
- **Removed:** the slice 1 gate's four workflows and S3 objects, `lhs-gate`, `lhs-gate-task`,
  `/lhs/ecs/gate`, `lhs-gate-done`, the gate outputs, and the gate entries in the `lhs-airflow`
  and `lhs-ecs-execution` policies. The `airflow/gate/` templates stay in git for the record.

**The checks** (scale 0.1; runs started with `aws mwaa-serverless start-workflow-run` as
`lhs-showcase-admin`; `lhs_daily` on `*/10` from the first apply until the last):

| Check | Result | Evidence |
|---|---|---|
| pytest with no network | Pass | 37 passed; ruff clean; shellcheck clean on `local/run.sh` |
| `plan` empty after apply | Pass | After the third apply: "No changes" |
| IAM simulation of `lhs-airflow` | Pass | 68 of 68 `simulate-principal-policy` cases as expected (with `aws:RequestedRegion`). Allowed: `ecs:RunTask` on `lhs-sim`, `lhs-dbt`, `lhs-reconcile` in cluster `lhs`; `DescribeTasks`/`StopTask` on the cluster's tasks; `iam:PassRole` to ECS for the three step roles and `lhs-ecs-execution`; the five Glue actions on the three bronze jobs; get, put, delete and list under `ops/airflow/`; its log group; `GetLogEvents` on `/lhs/ecs/{sim,dbt,reconcile}`. Denied: `lhs-gate` and other task definitions, another cluster, passing `lhs-bronze`, `lhs-airflow`, `lhs-gate-task` or `OrganizationAccountAccessRole`, passing a step role to Glue, `glue:UpdateJob`, other jobs, the rest of ops (state, dbt artifacts), landing, truth and lakehouse buckets, the Glue catalog, Athena, `PutMetricData`, `sts:AssumeRole`, other log groups |
| `lhs_backfill` from an empty stack | Pass | `as_of` 2026-11-12, scale 0.1: SUCCESS in 40 min 28 s; `reconcile` passed; `done/2026-11-12` and no `backfill-running` afterwards. Meanwhile each `lhs_daily` tick skipped at `resolve_day` (no marker, then `backfill-running`) |
| Catch-up | Pass | `done/` at 11-12 with yesterday 11-16: the runs at 16:30, 16:50, 17:10 and 18:00 UTC processed 11-13, 11-14, 11-15 and 11-16 in order, one each, `reconcile` passing every time (the 17:40 run was the stop-the-line test) |
| Stop the line | Pass | The 17:40 run took 11-16; both `dbt_day` attempts were stopped with `aws ecs stop-task` (at 17:48 and 17:52, while pending). The run FAILED, `reconcile` onwards UPSTREAM_FAILED, no `done/2026-11-16`. The 18:00 run took 11-16 again and passed. **One email** arrived (owner, 17:54 UTC: "task dbt_day failed (all attempts) in workflow lhs_daily-..., run vElEyOLNz9LG85W"); the run's own `Workflow Run Failed` and the retry event went only to the log |
| Dropped ticks send no email | Pass | Ticks during runs (16:40, 17:00, 17:20, 17:30, 17:50) each logged `Workflow Run Failed` with a null run id in `/aws/events/lhs-airflow`; SNS published nothing for them |
| No-op | Pass | 18:30 run: `resolve_day` skipped with "caught up: latest done day is 2026-11-16, and 2026-11-17 isn't over yet (UTC)"; run SUCCESS in about a minute. The API shows the skipped task as `NONE` |
| A Sunday runs `dbt_run.sh maintain` | Pass | 11-15: `dbt_maintenance_due` passed and `dbt_maintain` succeeded (339 s); `bronze_maintenance_due` skipped (not the 1st) |
| The same YAML in local Airflow | Pass | Before the destroy: `lhs_daily` from the same templates (rendered with that stack's values) processed 2026-11-04 green in 9 min 50 s, starting real ECS tasks and Glue, with both maintenance gates skipping (a Wednesday). After the slice: `run.sh` with this stack's `terraform output` loaded both DAGs, and a triggered `lhs_daily` skipped at `resolve_day` (caught up). Screenshots below |
| Durations don't grow at 0.5 vCPU | Partly | Container run times (ECS `startedAt` to `stoppedAt`), slice 2 at 1 vCPU / 4 GB vs now: `sim_run.sh day` 44 s vs 58-62 s; `dbt_run.sh day` 3 min 28 s vs 3 min 43 s to 4 min 51 s; `reconcile` 1 min 40 s vs 1 min 50 s to 2 min. The simulator is CPU-bound (14.6 s of CPU at 1 vCPU), so halving the vCPU adds about 15 s; dbt and reconcile wait on Athena and vary run to run. Kept at 0.5 vCPU / 1 GB: the difference is under a cent a week either way |

**Local Airflow screenshots** (the 2026-11-04 run; `docs/images/airflow/`):

![lhs_daily grid view, local Airflow](images/airflow/local-daily_grid.png)
![lhs_daily graph view, local Airflow](images/airflow/local-daily_graph.png)
![lhs_backfill graph view, local Airflow](images/airflow/local-backfill_graph.png)

**Run times:**

| Run | Time |
|---|---|
| `lhs_backfill` to 2026-11-12 | 40 min: `start_backfill` 10 s, `sim_backfill` 8 min (container 7 min 17 s at 2 vCPU / 4 GB), `bronze_backfill` 10 min 13 s, `dbt_backfill` 4 min 31 s, `reconcile` 2 min 29 s, `bronze_maintenance` 3 min 44 s, `dbt_maintain` 5 min 30 s, `finish_backfill` 11 s |
| `lhs_daily`, a day | 17-18 min: `resolve_day` 10 s, `sim` 1 min 42 s to 2 min 4 s, `bronze` 2 min to 2 min 39 s, `dbt_day` 4 min 29 s to 5 min, `reconcile` 2 min 26 s to 3 min 13 s, `mark_done` about 10 s, the two gates about 15 s; Airflow task times include worker and Fargate start-up |
| `lhs_daily`, a Sunday | 24 min (plus `dbt_maintain`) |
| `lhs_daily`, no-op | about 1 min |

**Findings:**

- **Unscheduling a workflow through Terraform needs `trigger_mode`.** The service derives the
  mode from the YAML's `schedule` on create, but on update Cloud Control resent the stored mode:
  changing the YAML from `*/10` to null failed with "Schedule expression is required when
  trigger mode is scheduled" (the gate removal in the same apply went through). `workflows.tf`
  now sets `trigger_mode` from `daily_schedule` (`scheduled` or `manual_only`).
- **The freshness alarm fires once on a fresh stack.** Created at 15:40, it went to ALARM at
  16:34 and back to OK at 17:34: a multi-day alarm evaluates hourly over complete hours, so its
  first evaluation saw only missing data (breaching), although `finish_backfill` had logged a
  day at 16:23. Both emails went out before the subscription was confirmed, so none arrived.
  In the real order (backfill unscheduled, then set `daily_schedule`, which enables the actions)
  the alarm is already in ALARM when actions turn on, and the first completed day sends one OK
  email.
- **The simulator backfill is slower on Fargate than on the laptop:** 7 min 17 s at 2 vCPU /
  4 GB against 163 s of wall time (292 s of CPU, 380 MB peak) on the laptop, plus the upload of
  about 600 MB from the task. Well inside its 45-minute timeout; a larger scale would want more
  vCPU in `local.backfill_task`.
- **A stopped ECS task fails the Airflow task cleanly,** even when stopped before its container
  started, and the retry starts a fresh task.
- **Local credentials:** `run.sh` writes the exported credentials of the profile it runs under to
  `.aws.env`. Under `lhs-showcase-admin`, the local Python tasks (`resolve_day`, `mark_done`)
  run as admin, while the ECS tasks still run as their own roles and the Glue jobs as
  `lhs-bronze`. The file is gitignored with mode 600 and the credentials expire with the SSO
  session; delete it after use (`run.sh` should eventually use a narrower profile).
- `terraform fmt -check` flags the owner's `terraform.tfvars` alignment (cosmetic, not in git).

**State left behind:** landing, bronze, silver and gold (prod) and `done/` at 2026-11-16 (scale
0.1, history from the backfill to 2026-11-12, then four daily runs); `lhs_daily` unscheduled and
the freshness alarm's actions disabled. The stack is still deployed; the image is the slice 2
build (b7889cc), pushed again after the rebuild with the same digest.

## As built: slice 4 (2026-11-17)

**Every done-when check passes.** The drill tore down slice 3's stack and rebuilt it with the
README's own steps, and the rebuilt silver and gold equal the old ones in every table. Three
Terraform runs, each with the owner's OK: the destroy (104 destroyed, 26 s), the first apply
(101 added, 63 s) and the second (3 added); `plan` empty afterwards. Before the drill, slice 3's
review nits were committed (767536a: the alert email says "up to and including mark_done", the
`tasks.py` comments point to `workflows.tf`, ADR 0023 decision 5 names `daily_schedule` null as
the mechanism), so the rebuilt workflows and the image come from one commit.

**What was added:** the README's "Running the showcase" (start, watch, stop, by hand), replacing
the pre-Airflow up/down steps; [docs/runbooks/showcase.md](runbooks/showcase.md) with the manual
steps (stale digest, the SNS confirmation, the image push, the backfill, catch-up, schedule,
stop order), what each alert means and the leftovers to expect after a destroy. No code or
Terraform change beyond the nits.

**The checks:**

| Check | Result | Evidence |
|---|---|---|
| The reference | Recorded | Before the destroy: `dbt run-operation fingerprint_all --target prod` as `lhs-dbt`, with `exclude: [_ingested_at, _run_id]` (bronze's per-load lineage), on slice 3's end state (`done/` at 2026-11-16, scale 0.1, backfill to 11-12 plus four daily runs): 25 tables, e.g. `transactions_versions` 1,659,296 rows, `fct_transactions` 830,548. No workflow run was active |
| `destroy` leaves none of the listed resources | Pass | Read-only profile right after: `mwaa-serverless list-workflows` 0; no ECS cluster, no ACTIVE task definition, no ECR repository; the only VPC is the account's default (`172.31.0.0/16`, predates the project); no `lhs-<acct>-*` bucket; **no log group at all** in the region (so none under `/lhs/` or `/aws/events/`); no EventBridge rule, alarm, metric filter or SNS topic; also no Glue job or database, no `lhs-*` role, only the `primary` Athena workgroup |
| `apply`, `image_push.sh`, `apply` again | Pass | `image.auto.tfvars` **deleted before the first apply** (slice 2's open point), so the first apply created no task definitions (101 = the old 104 less the three); the push from 767536a (84 s, warm Docker cache) wrote the new digest `sha256:478977eb…`, different from slice 2's because the commit is; the second apply added the three task definitions. The owner confirmed the SNS subscription between the applies |
| `lhs_backfill` | Pass | `as_of` 2026-11-12, scale 0.1: SUCCESS in 41 min 13 s (slice 3: 40 min 28 s); `done/2026-11-12` |
| Catch-up | Pass | Four `lhs_daily` runs started by hand, each after the previous ended (`daily_schedule` null throughout): 11-13, 11-14, 11-15 (Sunday: `dbt_maintain` ran, 313 s) and 11-16, one day per run, `reconcile` passing each time, in 16 min 49 s, 16 min 56 s, 23 min 25 s and 16 min 38 s |
| Same silver and gold fingerprints | **Pass: identical** | `fingerprint_all` on the rebuilt stack, same arguments: all 25 tables equal the reference in rows, checksum and column count (`diff` empty) |
| README: start, watch, stop | Pass | "Running the showcase", with the runbook for details |

**Why the catch-up was started by hand, not on a testing cron:** the drill started at 20:15 UTC
and needed about 2.5 hours. A scheduled `lhs_daily` still running at midnight UTC would have
taken 11-17 as well (it became "yesterday"), and the end state would no longer be slice 3's.
Manual runs process the same next-day-after-the-marker rule, stop exactly at 11-16, and saved
two applies (schedule, unschedule). Scheduled catch-up was already shown in slice 3.

**Step times** (Airflow task durations, including worker and Fargate start-up):

| Run | Times |
|---|---|
| `lhs_backfill` | `start_backfill` 10 s, `sim_backfill` 8 min 2 s, `bronze_backfill` 10 min 12 s, `dbt_backfill` 4 min 15 s, `reconcile` 2 min 33 s, `bronze_maintenance` 4 min 8 s, `dbt_maintain` 5 min 32 s, `finish_backfill` 9 s |
| `lhs_daily` (four days) | `resolve_day` 9-12 s, `sim` 1 min 44 s to 2 min, `bronze` 1 min 57 s to 2 min 25 s, `dbt_day` 4 min 48 s to 5 min 1 s, `reconcile` 2 min 20 s to 2 min 48 s, `mark_done` 9-14 s, each gate 8-14 s |
| The whole drill | destroy 26 s; apply, push, apply about 6 min; backfill 41 min; catch-up 78 min (four runs back to back) |

**Findings:**

- **CloudWatch metrics outlive `destroy`.** The rebuilt `lhs-pipeline-freshness` alarm went from
  INSUFFICIENT_DATA straight to OK at 21:24 UTC, before the new backfill had logged a day: the
  `lhs/pipeline DaysDone` data points from slice 3's runs (that afternoon) are still in
  CloudWatch, where metrics aren't resources and expire on their own (15 months), and the
  alarm's 30-hour window saw them. Harmless (they are real completed days of the same
  deterministic chain), but it means slice 3's "the alarm fires once on a fresh stack" holds only
  when the previous stack's last day is more than 30 hours old. The alarm's history also
  survives under its name (slice 3's ALARM and OK entries are still listed). Runbook updated.
- **ECS keeps deregistered task definitions** as INACTIVE revisions (8 after the destroy: revisions 1-2 of
  `lhs-sim`, `lhs-dbt` and `lhs-reconcile`, and slice 1's `lhs-gate`). They cost nothing and
  don't block re-creation (the rebuild registered revision 3 of each family); deleting them would be a manual
  `DeleteTaskDefinitions`, which ADR 0012 doesn't need.
- **No events reached `/aws/events/lhs-airflow` during the drill:** no retries, no failures, and
  no dropped ticks (the runs were manual and serial), so no alert email.
- **The destroy is fast (26 s) once no run is active;** the 104 resources include five
  force-destroyed buckets holding the scale 0.1 history.

**State left behind:** the rebuilt stack: landing, bronze, silver and gold (prod) and `done/` at
2026-11-16 (scale 0.1, backfill to 2026-11-12, then four daily runs), equal to slice 3's end
state; image 767536a; `lhs_daily` unscheduled and the freshness alarm's actions disabled. The
`_dev` databases are empty (they went with the destroy). Ready for slice 5.

## As built: slice 5 (2026-11-24)

**Every done-when check passes.** `lhs_daily` was scheduled `0 */4 * * *` at 2026-11-17
23:12:39 UTC (one apply, the owner's OK) on slice 4's rebuilt stack (scale 0.1, `done/` at
2026-11-16, image 767536a) and left alone for seven days. The day-by-day record, the hiccups
and every manual look are in [docs/showcase-week.md](showcase-week.md).

| Check | Result | Evidence |
|---|---|---|
| 7 consecutive daily runs, no manual action | Pass | `done/2026-11-17` to `done/2026-11-23`, one per calendar day (11-18 to 11-24); every look was read-only |
| `reconcile` passed every day, or failures explained | Pass | Passed in all seven day runs; the one failed run (11-21, `dbt_day` dispatched twice by the service) is explained in the hiccup log and healed by the next tick |
| Actual cost per day from Cost Explorer | Pass | The "as measured" table in the Cost section |
| Hiccup log complete | Pass | One failure, one alert email (owner-reported, 03:23 UTC 11-21), no retries, no dropped ticks; seven manual looks, all read-only |
| Within the $25 budget | Pass | $3.38 gross for the week, $0 net of credits |
| Destroyed, or kept up with the daily cost known | Owner's choice | About $0.48 a day gross if kept up |

**Findings:**

- **D4's outer retry earned its keep.** The duplicate dispatch consumed `dbt_day`'s only task
  retry, so the run failed; the missing marker made the 07:13 tick redo the day whole. It
  matches a known Airflow 3.x multi-scheduler race (apache/airflow #59378, fix #63266).
  `retries: 2` on the ECS steps would absorb one such duplicate inside the run; a candidate,
  not changed during the week.
- **The schedule's ticks fall at 13 minutes past,** phased from the workflow's update, not on
  the hour. Harmless for one day per day; days complete at about 03:30 UTC.
- **S3 requests are 84% of the cost and 80 times the estimate,** and they are `reconcile`'s.
  S3 server access logs (`terraform/lakehouse/s3_access_logs.tf`, applied 2026-11-24 after the
  week, kept since as the cost evidence: ADR 0028) show 11-25's 82,915 truth-bucket LISTs all
  from `lhs-reconcile` via Athena, between 03:25 and 03:27 UTC: 20,166 distinct `dt=` prefixes (8 tables × 2,521 days, 2020-01-01 to
  11-25), each listed 3-6 times. Partition projection enumerates every day in its range, and
  only 9,479 of those prefixes hold data (`merchants`: 1 of 2,521). An earlier note in the
  hiccup log called the source "not the chain's work"; that was wrong (11-21's failed run never
  reached `reconcile`). Fixes, none applied: monthly truth partitions (about 30 times fewer
  LISTs, changes ADR 0011's layout), registered partitions instead of projection (about half),
  or reading each truth table once per reconcile (about a quarter). **Applied 2026-11-26 as
  ADR 0024** (each reconcile copies each truth table once): truth LISTs fell from 82,915 to
  about 34,000 a day and the daily cost from about $0.47 to $0.24 gross (11-27 to 11-29).
  **Then ADR 0025** (registered partitions, deployed 2026-11-30): 9,819 truth LISTs on 12-01,
  and about $0.13 a day gross (Cost Explorer's estimate).
- **Step times held steady:** day runs 16 min 14 s to 17 min 13 s, 23 min 27 s with Sunday's
  `dbt_maintain`; no-op runs about a minute.

## ADRs

- [0021](adr/0021-airflow-runs-on-mwaa-serverless-with-local-airflow-for-development.md):
  Airflow runs on MWAA Serverless, with local Airflow for development and demos (D1, with D6-D8's
  Serverless-shaped choices); MWAA provisioned as the fallback if slice 1's gate fails.
- [0022](adr/0022-pipeline-steps-run-as-ecs-tasks-under-their-own-roles.md): pipeline steps run
  as ECS tasks under their own roles; Airflow holds no data access (D2, D3).
- [0023](adr/0023-daily-runs-take-the-next-day-from-the-chains-own-watermark.md): daily runs take
  the next day from the chain's own watermark (D4); amends ADR 0007 decision 4, which now says so.
- No ADR 0012 exception: slice 1 found MWAA Serverless snapshots its source objects, so the
  airflow bucket stays unversioned (content-hashed keys force updates instead).

## Out of scope for this phase

- CI (building the image or running tests on push); D6 C names the path.
- Anything publicly reachable (a live dashboard, a public Airflow UI); the showcase is
  published as write-ups and screenshots.
- Cosmos and per-model dbt tasks (D2 C).
- Engine access (Snowflake, Databricks, MotherDuck), Lake Formation, streaming, data contracts.
- Scale 1; the AWS slices and the showcase week run at scale 0.1.
- High availability beyond what the managed services give.

## Decisions for the owner

All accepted as recommended by the owner on 2026-11-16 (ADRs 0021-0023). Item 9's timing is
still open.

1. **D1, where Airflow runs:** MWAA Serverless as the deployed orchestrator, local Docker Airflow
   for development, screenshots and demos, MWAA `mw1.micro` as the fallback if slice 1's gate
   fails (recommended; about $1.30 for the showcase week against about $57 on MWAA).
2. **D2, how steps run:** ECS Fargate tasks from one image for the scripts, `GlueJobOperator`
   for Glue (recommended).
3. **D3, roles:** reuse the three step roles as ECS task roles; a new `lhs-airflow` execution
   role with no data access (recommended). Includes the small `sim_run.sh` fix so its profile
   default doesn't apply in a container.
4. **D4, which day a run processes:** the chain's own watermark (`done/` markers in ops), a run
   every 4 hours that processes the next day up to yesterday, and a manual backfill workflow
   (recommended); this amends ADR 0007's mechanism. Sub-decision: does a failed reconciliation
   stop the line (recommended: yes)?
5. **D5, retries:** per task as in the table, within Serverless's limits (recommended).
6. **D6, shipping:** workflows and code package deployed by Terraform (possibly through the
   `awscc` provider); the image built by `scripts/image_push.sh` and pinned by digest
   (recommended).
7. **D7, logs and alerts:** Terraform-owned log groups; EventBridge failure events and a
   freshness alarm to SNS email (recommended).
8. **D8, maintenance:** inside the daily workflow after `mark_done`, dbt weekly and bronze monthly
   as bronze D6 decided (recommended), or bronze weekly too, which amends bronze D6.
9. **Showcase week:** when to run it, whether the stack stays up afterwards, and (only if D1 falls
   back to A) raising the budget to about $75 for that month.
