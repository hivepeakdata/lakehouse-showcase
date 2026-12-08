# Runbook: opening, running and closing a streaming window

Why this exists: streaming runs only in windows (ADR 0029). MSK Serverless, the Glue VPC
connection and the interface endpoints bill by the hour (about $1.50 an hour in all, D9), so they
exist only while `streaming_enabled = true` in `terraform/lakehouse/terraform.tfvars`. Opening and
closing a window are Terraform applies, each with the owner's OK; between them a workflow
(`lhs_stream_window`) or the manual steps below replay landing days and prove them. Design:
[docs/streaming-design.md](../streaming-design.md); ADRs 0029-0034.

Everything runs as `lhs-showcase-admin` in `us-west-2`, from `terraform/lakehouse`, unless it says
otherwise. Every apply shows its plan first; read the counts.

```bash
aws sso login --sso-session lhs
export AWS_PROFILE=lhs-showcase-admin AWS_REGION=us-west-2
ACCT="$(aws sts get-caller-identity --query Account --output text)"
```

## Before opening: the schema (ADR 0041)

Since phase 3 slice 4 the stream is Avro on `lhs.transactions.v2`, and the producer refuses to
run unless the registry holds its exact schema as an `AVAILABLE` version. If `platforms.yml`
changed, regenerate (`cd simulator && uv run sim avro-schema`), commit, apply (Terraform
registers the version), push a new image (`scripts/image_push.sh`), apply again. Then check:

```bash
aws glue list-schema-versions --schema-id RegistryName=lhs,SchemaName=lhs.transactions.v2 \
    --query 'Schemas[].[VersionNumber,Status]' --output text
```

The newest version must be `AVAILABLE` and `terraform plan` empty. A `FAILURE` version means
the registry refused the change as not BACKWARD compatible; the apply still said "complete"
(the provider doesn't surface it). Revert the spec change or make it compatible; don't open a
window, `create-topic` would fail.

## Before opening: which days

The stream's watermark is never reset (ADR 0034) and a day streamed in two windows fails
`stream check` (a new cluster restarts offsets at 0), so **replay only landing days after the
last streamed day**, and only days already through the batch chain (`stream check` compares with
bronze):

```bash
aws s3 ls "s3://lhs-$ACCT-ops/airflow/streamed/" | tail -1   # last streamed day
aws s3 ls "s3://lhs-$ACCT-ops/airflow/done/" | tail -1       # last day in bronze
```

Nothing new between them means waiting for `lhs_daily` (every 4 hours, a day once it is over in
UTC). To stream earlier days again, both `lhs_stream` tables must be dropped first (and the
`streamed/` markers deleted), which throws away the earlier proof. A `lhs_backfill` rebuilds
bronze, so the earlier streamed days stop matching; the same applies.

## Open

1. In `terraform.tfvars`, set `streaming_enabled = true` (the file is the switch: a window opened
   with `-var` closes at the next plain apply; slice 1).
2. `terraform plan`, then `terraform apply` with the owner's OK. Slice 3: 8 to add, 2 to change,
   1 to replace; 3.5 minutes, nearly all of it MSK Serverless. The window's cost starts now.
3. Check: `terraform output -raw msk_bootstrap` is an address, not `none`.

The apply also sets an 8-hour guard: one email to the alert address if the window is still open
then.

## Run: the workflow

`lhs_stream_window` does the whole middle: picks the days, creates the topic, runs the Glue job
with `--stop-when-idle 120` beside the producer, runs `stream check`, writes `streamed/<D>`, and
maintains both tables (below, "Maintain").

```bash
arn="$(terraform output -json workflow_arns | jq -r .lhs_stream_window)"
aws mwaa-serverless start-workflow-run --workflow-arn "$arn" \
    --override-parameters '{"speed": "1440"}'          # or "first", "last", "shuffle_seconds"
aws mwaa-serverless list-task-instances --workflow-arn "$arn" --run-id <run id>
```

Parameters, all optional: `first` (default: the day after the latest `streamed/`), `last`
(default: the latest `done/`), `speed` (default 1440 = a day a minute; 288 = a day in five
minutes; 0 = as fast as it can), `shuffle_seconds` (default 300: late events for the watermark).
Any subset works (2026-12-07: `speed` alone). If a run ever fails at once with "User template
error", start it again with all four (the streaming design's slice 4 section says why). It
refuses ranges that break the rules above, or that would replay for more than 45 minutes.

Timings (slice 4, one day at speed 288: 18 minutes): about 2 minutes queued before the first
task; the topic 1.5 minutes; the job's query up about 2 minutes after it starts; the replay
days × 1440 / speed minutes; the job stops itself 2 minutes after the last event; the check about
2 minutes. `/lhs/airflow` has the Python tasks' logs.

If it fails: `stream` retries twice and `check` twice (below); `replay` never retries, because a
second replay would put every message on the topic twice and the check would fail. If `replay`
failed, the topic holds part of a day: close the window, then delete the checkpoint as usual; a
new window's new topic starts clean, but the partly streamed day is in `transaction_events`, so
it can't be streamed again without dropping the tables. It has no `streamed/` marker either,
so the workflow's defaults would pick it again and fail the check: start the next run with
`first` set to the day after it (for example `{"first": "<D+1>"}`), and note the skipped day in
the window's record. Don't write a `streamed/` marker for it: the marker means the check passed.
If only `check` or `mark_streamed` failed, run the check by hand (below) and write the markers
once it passes:
`aws s3 cp - "s3://lhs-$ACCT-ops/airflow/streamed/<D>" < /dev/null`.

## Run: by hand

The same steps without Airflow, for a demo you drive, or when the workflow can't run.

```bash
net="$(terraform output -json stream_producer_network)"
subnets="$(jq -r '.subnets | join(",")' <<<"$net")"
sg="$(jq -r .security_group <<<"$net")"
producer() {   # run the producer task with a command, print its task ARN
  aws ecs run-task --cluster lhs --launch-type FARGATE --task-definition lhs-stream-producer \
    --network-configuration "awsvpcConfiguration={subnets=[$subnets],securityGroups=[$sg],assignPublicIp=ENABLED}" \
    --overrides "{\"containerOverrides\":[{\"name\":\"pipeline\",\"command\":$1}]}" \
    --query 'tasks[0].taskArn' --output text
}
```

1. **Topic first** (slice 1: the job fails if it starts before the topic exists), and with
   `retention.ms=-1` (slice 2: messages carry event time, so the default retention deletes a
   replayed day within minutes). Wait for the task to stop with exit code 0:

   ```bash
   t="$(producer '["scripts/stream_produce.sh","create-topic"]')"
   aws ecs wait tasks-stopped --cluster lhs --tasks "$t"
   aws ecs describe-tasks --cluster lhs --tasks "$t" --query 'tasks[0].containers[0].exitCode'
   ```

2. **Start the job.** It runs until stopped; add `"--stop-when-idle":"120"` to end by itself.

   ```bash
   aws glue start-job-run --job-name lhs-stream-transactions
   ```

   The query is up when `/lhs/glue/stream/output` shows `lhs_stream: lhs.transactions.v2 ->
   lhs.lhs_stream`, about 2 minutes later (after a line naming the Avro writer schema
   versions it read from the registry; ADR 0041).

3. **Replay** the days, once:

   ```bash
   producer '["scripts/stream_produce.sh","replay","2026-12-04","2026-12-04","--speed","1440","--shuffle-seconds","300"]'
   ```

   Its log (`/lhs/ecs/stream-producer`) ends with the delivered count; the job's output log has a
   line per micro-batch (`lhs_stream batch N: ... events`).

4. **Wait** until a minute after the producer's last day, then for a batch line with no new
   events (or `empty`). The last 10 minutes of event time stay open in `spend_by_minute` (the
   watermark); the check reports them.

5. **Stop the job:**

   ```bash
   run="$(aws glue get-job-runs --job-name lhs-stream-transactions \
       --query 'JobRuns[?JobRunState==`RUNNING`].Id' --output text)"
   aws glue batch-stop-job-run --job-name lhs-stream-transactions --job-run-ids "$run"
   ```

6. **Check**, on Glue (once the run is STOPPED; see "Starting right after a stop") or locally with
   the read-only profile (`spark/`, about a minute):

   ```bash
   aws glue start-job-run --job-name lhs-stream-transactions \
       --arguments '{"--run-mode":"check","--days":"2026-12-04:2026-12-04"}'
   # or, in spark/:
   eval "$(aws configure export-credentials --profile lhs-showcase-readonly --format env)"
   uv run stream check --region us-west-2 --warehouse "s3://lhs-$ACCT-lakehouse/warehouse" \
       --from 2026-12-04 --to 2026-12-04
   ```

7. **Mark** the days once the check passed (the workflow's resolver reads these):
   `aws s3 cp - "s3://lhs-$ACCT-ops/airflow/streamed/2026-12-04" < /dev/null`.

8. **Maintain** (below), now or after closing.

## Maintain

Compaction, snapshot expiry and orphan removal for both `lhs_stream` tables (streaming design,
"Maintenance for lhs_stream"). The workflow runs it as its last step, `maintain`. By hand, after
the manual steps above or after closing the window, start the same Glue job in another mode. It
works with or without a window: it reaches only S3 and the catalog, so it needs no VPC.

```bash
aws glue start-job-run --job-name lhs-stream-transactions --arguments '{"--run-mode":"maintain"}'
# options: "--snapshot-days" (7), "--orphan-days" (3, at least 1), "--verify" changed | full
```

- **Never while a stream runs.** The job allows one run at a time, so Glue refuses this start
  (`ConcurrentRunsExceededException`) while a stream or check run is on. Wait for it to end, or
  15 s after a stop, and start again.
- **What the output log says** (`/lhs/glue/stream/output`), one line per table:
  `lhs_stream maintenance transaction_events data files N -> 1 ... rows R unchanged, 1
  compaction(s) checksummed  watermark W kept`. The watermark snapshot (ADR 0034) is never
  expired, so the last window's small files stay referenced until a later window's commits and
  a week have passed. That's expected.
- **If it fails with `MaintenanceChangedData`:** a guard saw a difference (rows, a compaction's
  checksum, a deleted live file, or the watermark snapshot). Don't retry to get past it: a retry
  checks every compaction still on record again, so it fails the same way. Stop and look; the
  previous snapshot is still there to time-travel to (`VERSION AS OF`), because the run stops
  before expiry.
- It costs about 4 minutes of 2 DPU, about $0.04, plus the window's hourly cost if one is open.

## Recover

- **Starting right after a stop:** `start-job-run` within seconds of the run reaching STOPPED
  fails with `ConcurrentRunsExceededException`. Wait about 15 s and start again (slice 3: 12 s
  was enough).
- **A run that died mid-batch takes two starts** (slice 3; slice 4 showed it is Spark 4.1.1's
  Kafka source, so `--user-jars-first true` doesn't help). The
  first restart replays the unfinished batch from the checkpoint, commits it (the batch-id guards
  make that exactly once), then fails with a `NullPointerException` in
  `KafkaMicroBatchStream.metrics`. Start once more: that run begins a new batch and goes on. The
  workflow's two `stream` retries cover it.
- **A failed `stream check`** names the day and what differs (rows, checksum, parse errors, the
  aggregate). Extra rows usually mean a day was replayed twice: see "Before opening".

## Close

Do this as soon as the work in the window is done: the cluster bills by the hour.

1. **No job running:** `aws glue get-job-runs --job-name lhs-stream-transactions --query
   'JobRuns[?JobRunState==`RUNNING`].Id'` is empty (stop it as in step 5 if not). A job left
   running when the cluster goes fails at its next batch; its 6-hour timeout ends it at the latest.
2. In `terraform.tfvars`, set `streaming_enabled = false`.
3. `terraform plan`, then `terraform apply` with the owner's OK. Slice 3: 1 to add, 2 to change,
   8 to destroy; 2.5 minutes.
4. **Delete the checkpoint** (D2: its offsets mean nothing against the next window's new cluster;
   the next window would otherwise fail or skip messages). Look first, then delete, with the
   owner's OK:

   ```bash
   aws s3 ls "s3://lhs-$ACCT-ops/streaming/checkpoints/" --recursive | head
   aws s3 rm "s3://lhs-$ACCT-ops/streaming/checkpoints/lhs_stream/" --recursive
   ```

5. `terraform plan` shows no changes.

The Iceberg tables in `lhs_stream` stay: they are the result (D2).

## What it cost

The window shows on the bill a day or more later (slices 1 and 3 had not posted their MSK
charges 24 hours on). By service for the day of the window, with the read-only profile (Cost
Explorer answers from `us-east-1`):

```bash
aws ce get-cost-and-usage --profile lhs-showcase-readonly --region us-east-1 \
    --time-period Start=2026-12-05,End=2026-12-06 --granularity DAILY --metrics UnblendedCost \
    --group-by Type=DIMENSION,Key=SERVICE --output json \
  | jq -r '.ResultsByTime[].Groups[] | "\(.Keys[0]) \(.Metrics.UnblendedCost.Amount)"'
```

Expect MSK (about $0.75 a cluster-hour), Glue (2 DPU, about $0.31 a DPU-hour while the job runs)
and VPC (endpoints, about $0.08 an hour). Divide by the window's hours for the cost per hour.
Slice 4: about $1.46 an hour with the job running; its 94-minute window billed about $1.65.
Endpoints bill each started hour, so a window just over an hour pays two. Most of a window is
waiting, so have the run ready before opening it, and close as soon as the check passes.
