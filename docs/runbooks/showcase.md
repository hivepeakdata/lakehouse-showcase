# Runbook: starting, watching and stopping the showcase

Why this exists: the pipeline runs itself once it is up, but bringing it up has steps Terraform
can't do (building and pushing the image, confirming the alert email, starting the backfill),
and stopping it has an order that matters. The README has the short version; this is the long
one, with timings from the Airflow slice 4 drill (scale 0.1) and what to do when a step goes
wrong. Design: [docs/airflow-design.md](../airflow-design.md); ADRs 0021-0023.

Everything runs as `lhs-showcase-admin` in `us-west-2` unless it says otherwise, from
`terraform/lakehouse`. Every `apply` and `destroy` shows its plan first; read the counts.

## Start

1. **Sign in:** `aws sso login --sso-session lhs`.
2. **Stale image digest:** `rm -f image.auto.tfvars`. After a destroy it names a digest from a
   repository that no longer exists. Left in place, the first apply would create task
   definitions pointing at a missing image (harmless until a task runs, then every ECS step
   fails to pull). Without it the first apply creates no task definitions.
3. **First apply:** `terraform apply`. About 2 minutes; about 100 resources (the drill: 101).
   `daily_schedule` must be unset in `terraform.tfvars`: `lhs_daily` stays manual until the
   backfill is done.
4. **Confirm the alert subscription:** the apply makes SNS send "AWS Notification - Subscription
   Confirmation" to `alert_email`. Click its link. Until then alerts are silently dropped (slice
   3 lost two alarm emails this way). Check:
   `aws sns list-subscriptions-by-topic --topic-arn "$(terraform output -raw alerts_topic_arn)"`
   shows a subscription ARN, not `PendingConfirmation`.
5. **Push the image:** `AWS_PROFILE=lhs-showcase-admin ../../scripts/image_push.sh`. It builds
   the committed HEAD (uncommitted changes are not in the image; it warns), pushes, and writes
   the digest to `image.auto.tfvars`. A few minutes with Docker's cache, longer from cold.
6. **Second apply:** `terraform apply` creates the three task definitions pinned to that
   digest (3 to add). `terraform plan` is then empty.
7. **Backfill:** start `lhs_backfill` with `as_of` = the day before launch (UTC) and `scale`:

   ```bash
   export AWS_PROFILE=lhs-showcase-admin AWS_REGION=us-west-2
   arn="$(terraform output -json workflow_arns | jq -r .lhs_backfill)"
   aws mwaa-serverless start-workflow-run --workflow-arn "$arn" \
       --override-parameters '{"as_of": "2026-11-12", "scale": "0.1"}'
   ```

   About 40 minutes: simulator 8, bronze backfill 10, dbt backfill 5, reconcile 2-3, bronze and
   dbt maintenance 9. It ends with `done/<as_of>` in `s3://lhs-<acct>-ops/airflow/` and no
   `backfill-running` marker.
8. **Catch up (only if `as_of` is before yesterday):** start `lhs_daily` by hand once per
   missing day, each after the previous run ended (a second run is refused while one is
   active). Each run takes the next day after the latest `done/` marker, 17-24 minutes:

   ```bash
   aws mwaa-serverless start-workflow-run \
       --workflow-arn "$(terraform output -json workflow_arns | jq -r .lhs_daily)"
   ```

   Or skip this step: once scheduled, the 4-hourly runs catch up one day per run.
9. **Schedule:** set `daily_schedule = "0 */4 * * *"` in `terraform.tfvars` and `terraform apply`
   (the workflow and the alarm change). The freshness alarm's emails turn on with it. The
   alarm's first state depends on history: CloudWatch metrics outlive a destroy, so within 30
   hours of the last stack's runs the alarm sees their days and starts in OK (slice 4); on a
   stack with no recent history it starts in ALARM (it evaluates complete hours and treats
   missing data as breaching; slice 3), and the next completed day sends one OK email. That
   email is expected.

## Watch

| Question | Where |
|---|---|
| Which days are done? | `aws s3 ls s3://lhs-<acct>-ops/airflow/done/` (one marker per day, written after `reconcile` passed) |
| Is a run going, and how far? | `aws mwaa-serverless list-workflow-runs --workflow-arn <arn>`, then `list-task-instances --workflow-arn <arn> --run-id <id>`; or the MWAA Serverless console. A skipped task shows as `NONE` |
| Why did a task fail? | `/lhs/airflow` (one stream per task attempt), then the step's own group: `/lhs/ecs/sim`, `/lhs/ecs/dbt`, `/lhs/ecs/reconcile`, `/lhs/glue/bronze` |
| Every failure, retry, timeout and dropped tick | `/aws/events/lhs-airflow` (the hiccup log's raw material) |
| dbt's per-model results | `s3://lhs-<acct>-ops/dbt/<date>/<run id>/run_results.json` |
| Freshness | alarm `lhs-pipeline-freshness` (no day completed for 30 hours) |
| The same data from MotherDuck and DuckDB | in `motherduck/`: `uv run md secret` (a full hour of `lhs-motherduck` credentials; after a rebuild too), then `md queries` (the showcase queries on Athena and MotherDuck, same rows required) or `md check` (every silver and gold table fingerprinted on Athena, MotherDuck and plain DuckDB at the same snapshot, about three minutes). See `motherduck/README.md` |
| The Airflow UI | `AWS_PROFILE=lhs-showcase-admin airflow/local/run.sh`, local Docker Airflow on 127.0.0.1:8080 running the same YAML against the same stack. Don't trigger a run there while `lhs_daily` is scheduled in AWS: the two schedulers don't see each other's runs. Afterwards `docker compose -f airflow/local/docker-compose.yml down && rm airflow/local/.aws.env` |

**What the emails mean.** "task X failed (all attempts)" is one email per failed task, after its
retries. For a `lhs_daily` task up to and including `mark_done`, the day has no marker and the
next run (4 hours later) redoes it whole: wait for one more attempt before acting, unless the
log shows a cause that won't heal (a reconciliation failure is a real divergence). A failed
maintenance task doesn't hold up the next day. A failed `lhs_backfill` task leaves
`backfill-running`, so `lhs_daily` skips until a backfill succeeds: fix the cause and start the
backfill again (it replaces the history). The freshness alarm means 30 hours without a
completed day: check that `lhs_daily` is scheduled and look at its last runs.

**Rerunning a day by hand** isn't needed: a failed day is retried by the next run. To force an
earlier retry, start `lhs_daily` manually (refused if a run is active).

## Stop

1. **Unschedule:** remove `daily_schedule` from `terraform.tfvars` and `terraform apply` (the
   workflow's trigger mode becomes `manual_only`; the alarm's actions turn off).
2. **Let the last run end:** `aws mwaa-serverless list-workflow-runs` for both workflows until
   none is running (at most about 25 minutes), or stop it with `stop-workflow-run`. A workflow
   with an active run can't be deleted, and the destroy would fail part-way (slice 1).
3. **Destroy:** `terraform destroy` (about 100 resources, under a minute). Buckets go with their
   contents; the account, Identity Center, SCPs, CloudTrail, the budget and Terraform state stay.
4. **Check** with the read-only profile (`lhs-showcase-readonly`): no workflows
   (`aws mwaa-serverless list-workflows`), no ECS cluster, no ECR repository, no `lhs-*` buckets,
   no `/lhs/*` or `/aws/events/lhs-*` log groups, no EventBridge rules, no alarm, no SNS topic.
   What stays and is expected: the account's default VPC (it predates the project) and the
   task-definition revisions, which ECS keeps as INACTIVE after Terraform deregisters them
   (free; ECS deletes INACTIVE revisions only if asked).
5. **MotherDuck** needs nothing: its `lhs` database is only a pointer to the Glue catalog, and
   its secret expires within the hour. After the next rebuild, one `md secret` makes it work
   again (slice 3's drill, with only the role replaced).

## When something goes wrong

- **`InvalidClientTokenId` from a laptop command after a rebuild:** a cached CLI session for a
  role that was recreated. Delete the `~/.aws/cli/cache` file that names the role.
- **Unscheduling fails with "Schedule expression is required when trigger mode is scheduled":**
  `trigger_mode` isn't following `daily_schedule`; `workflows.tf` sets it explicitly (slice 3).
- **The backfill fails at the simulator with a timeout** at a larger scale: give
  `local.backfill_task` more vCPU (2 vCPU / 4 GB takes about 7 minutes at scale 0.1).
- **The destroy fails on a workflow:** a run is active; stop it and destroy again.
