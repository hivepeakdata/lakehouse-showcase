# ADR 0022: Pipeline steps run as ECS tasks under their own roles; Airflow holds no data access

- Status: Accepted (extends ADR 0009 item 4 and ADR 0017 decision 4 into orchestration)
- Date: 2026-11-16

## Context

The scripts the scheduler calls (`sim_run.sh`, `dbt_run.sh`) take their credentials from the
caller and assume no role (silver-gold D9). Each step already has its own role, exercised by
hand from the CLI: `lhs-simulator-writer`, `lhs-dbt` and `lhs-reconcile`; bronze runs in Glue
under `lhs-bronze`. ADR 0009 says the owner assumes locally the same role the scheduler will
use, and ADR 0017 says the step that builds silver never holds credentials that can read truth.

MWAA Serverless (ADR 0021) runs each workflow as **one** execution role shared by all its tasks,
and its own Python and Bash tasks can reach only S3, ECR and CloudWatch, not STS, Glue or Athena.
So the scripts can't run inside Airflow, and if they could, every step would share one identity
([Airflow design](../airflow-design.md), D2 and D3).

## Decision

1. **The scripts run as ECS Fargate tasks** started by `EcsRunTaskOperator`, from one ARM64
   image holding the repo, the AWS CLI, uv, and the `simulator/` and `dbt/` environments synced
   with `--frozen` at build time, so a run downloads nothing. The task runs the same command
   with the same arguments as the laptop. Glue jobs are started with `GlueJobOperator`.
2. **One task definition per role,** reusing the existing step roles as task roles: `lhs-sim`
   (`lhs-simulator-writer`), `lhs-dbt` (`lhs-dbt`, for `day`, `backfill` and `maintain`) and
   `lhs-reconcile` (`lhs-reconcile`). Each role's trust gains `ecs-tasks.amazonaws.com` with
   `aws:SourceAccount` (and `aws:SourceArn` on the account's ECS resources: ECS can't narrow
   it to a cluster) next to the existing Identity Center statement, so CLI profiles keep
   working and nothing is widened.
3. **The workflows' execution role, `lhs-airflow`, has no data access.** It can run the three
   task definitions, pass exactly the three task roles and the task execution role (with
   `iam:PassedToService = ecs-tasks.amazonaws.com`), start and read the three bronze Glue jobs,
   read the ECS log groups, read and write `ops/airflow/` (ADR 0023's markers), write its log
   group. Nothing on the data buckets, the Glue catalog or Athena. (No
   `cloudwatch:PutMetricData`: slice 1 found Serverless tasks can't reach the metrics
   endpoint, so metrics come from log metric filters; and `glue:GetJob` is needed, because the
   Serverless operator checks the job exists before starting it.)
4. **A separate task execution role,** `lhs-ecs-execution`, pulls the image and writes the ECS
   log groups, as ECS intends.
5. **Tasks run in public subnets with a public IP, egress only,** with an S3 gateway endpoint:
   no NAT gateway and no private subnets. The VPC is Terraform-owned and goes with `destroy`.
6. **The image is built and pushed by `scripts/image_push.sh`** and the task definitions pin it
   by digest, so a week's runs provably used one build. The script builds from
   `git archive <commit>`, so an image holds exactly one commit, and writes the digest to a
   gitignored `image.auto.tfvars` that the next `apply` reads (slice 2). CI building on push is the production
   path, out of scope here.

## Alternatives considered

- **`BashOperator` inside Airflow.** Not possible on Serverless (no route to STS, Glue, Athena).
  On provisioned MWAA, dbt-core's pins clash with Airflow's constraints, and every step would
  run as one role.
- **astronomer-cosmos, one Airflow task per dbt model.** Per-model retries and visibility, but
  it bypasses `dbt_run.sh` (bounds, artifacts, the "reconcile must run a test" check), means
  about 160 tasks a day, and isn't available on Serverless. `run_results.json` in `ops/dbt/`
  already records per-model results. A later option if per-model views become a demo's point.
- **A separate reconciliation workflow with a truth-reading execution role.** Uses Serverless's
  own isolation unit, but splits the chain's ordering across workflows for no gain: with ECS
  tasks the Airflow task never reads truth itself.
- **One execution role with every permission.** Simplest, and breaks ADR 0010 and 0017: the
  role that builds silver could read truth.
- **Terraform building the image (`local-exec`).** `apply` alone again, but not plan-able and
  needs Docker wherever Terraform runs.

## Consequences

- ADR 0017's boundary holds per process: `dbt_run.sh day` runs with only `lhs-dbt`'s
  credentials, and slice 2 shows `reconcile` denied on `lhs_truth` under that task definition.
- `lhs-airflow` can start a task as `lhs-reconcile`, so whoever controls the workflow
  definitions can run a command with truth access. True of any orchestrator: the boundary is
  between steps, not between the orchestrator and the roles.
- The image runs under any orchestrator (MWAA Serverless, MWAA, local Airflow) or by hand with
  `aws ecs run-task`, so ADR 0021's fallback costs no task code.
- A rebuild gains a step: `apply`, `image_push.sh`, `apply` again with the digest.
- Fargate start-up adds 30-60 s per step.
- `sim_run.sh` defaulted `AWS_PROFILE` to `lhs-simulator`, which doesn't exist in a container.
  Slice 2 made the default apply only when no other credentials are present, a bug fix that
  brings it in line with D9's "credentials come from the caller".
