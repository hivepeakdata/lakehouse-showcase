# What the showcase costs

Phase 3, slice 5 ([design D7](phase3-design.md#d7-the-cost-write-up)). Four questions, each
answered with numbers that carry a source and a date: what a day costs, what a run costs, what
streaming costs, and what it would cost at other scales or in production. Measured figures come
from Cost Explorer, the AWS APIs that report usage, and this repo's own measurements. Figures in
the "what if" section are **estimates**: each shows its arithmetic and its assumptions.

All amounts are US dollars, `us-west-2`, **gross**: usage before credits and tax
(`RECORD_TYPE = Usage`, `UnblendedCost`), unless a line says net. Why gross: in November the
account's promotional credits netted every charge to $0, so net figures would say the stack is
free (see [the data's limits](#the-datas-limits)).

## The short answer

- **Everything, from the first charge to 2026-12-08: $23.15 gross, $4.30 billable.** November
  $18.93, all of it covered by credits; December to the 8th $4.22 plus $0.08 tax, with no
  credits (source C2).
- **A quiet day with the stack up and `lhs_daily` scheduled: about $0.14** (C1, mean of
  12-01, 12-04 and 12-06). One daily run is about $0.125 of that; the rest is five no-op ticks
  and storage. **Since 2026-12-09 `lhs_daily` is unscheduled** (manual only, freshness alarm
  off), so the stack costs only its storage, about $0.006 a day ([§1](#1-what-does-a-day-cost)).
- **A streaming hour: about $1.46 with the job running**, measured in streaming slice 4; almost
  all of it is uptime (MSK Serverless $0.75 an hour, the Glue job $0.62), not data.
- **The day got 3.4 times cheaper after it ran:** about $0.48 in the showcase week, $0.24 after
  ADR 0024, $0.14 after ADR 0025. Each step removed S3 LIST requests from reconciliation,
  found with the S3 access logs (ADR 0028).
- **An agent answer: about $0.04 to $0.05** (Sonnet 4.6 on Bedrock, measured on 40 questions
  per arm in phase 4's evaluation, E); the model is over 99% of it, Athena about $0.0001.
- **The GCP path (phase 5): under a tenth of a cent of Google usage for everything so far**
  (4,667 messages, two warehouses, at list prices, measured from Cloud Monitoring's usage
  metrics; Cloud Billing hadn't closed 2026-12-16 when this was read), and nothing while idle.
  Its Snowflake side cost about 0.43 credits that day, and almost none of it was Snowpipe
  (0.000006 credits): it was warehouse time for checks, set-up and one drill's polling
  ([§3c](#3c-what-does-the-gcp-path-cost-phase-5)). **The Beam pipeline's one Dataflow run
  (slice 5): about $0.075**, nearly all of it 43 minutes of one worker waiting for its drain.
- **At the showcase's size, per-run and per-request floors set the cost, not data volume.**
  That's why running the same chain hourly would cost about 20 times as much
  (estimate E2), while ten times the data would cost under three times as much (E1).

## Sources

Every number below cites one of these. Prices were read from the AWS Price List API, not
memory.

| Id | What | Read |
|---|---|---|
| C1 | `scripts/cost_report.sh --from 2026-11-01 --to 2026-12-09` (member account, profile `lhs-showcase-readonly`): per day, per service, per usage type with quantities, per `root` tag | 2026-12-08 17:28 UTC |
| C2 | The same with `--profile lhs-mgmt-admin --accounts` (the management account sees both accounts), plus one `ce get-cost-and-usage` grouped by `RECORD_TYPE`, monthly, 2026-08-01 to 12-09 | 2026-12-08 17:35 UTC |
| P | AWS Price List API, `aws pricing get-products` (us-east-1 endpoint), by `usagetype` for `us-west-2`; the table in [unit prices](#unit-prices) | 2026-12-08 |
| D | AWS pricing pages through the AWS documentation search: Glue (billed per second, 1-minute minimum for Glue 2.0 and later; Schema Registry at no charge), Lake Formation (permissions at no charge), S3 Bucket Keys (KMS requests "up to 99 percent" fewer), MWAA Serverless (billed per task-hour) | 2026-12-08 |
| G | `aws glue get-job-runs`: `DPUSeconds` per job run | 2026-12-08 |
| A | `aws athena batch-get-query-execution` in workgroups `lhs-dbt` and `lhs-reconcile`: queries and `DataScannedInBytes` | 2026-12-08 |
| W | `aws mwaa-serverless list-task-instances` for the backfill run: task durations | 2026-12-08 |
| L | S3 server access logs for 2026-12-08 (ADR 0028), every zone bucket | 2026-12-08 |
| B | `aws budgets describe-budget` for `lhs-monthly-cost`; `aws freetier get-account-plan-state` | 2026-12-08 |
| T | `aws cloudtrail lookup-events` (member account, `lhs-showcase-readonly`) for `CreateVpcEndpoint` and `DeleteVpcEndpoints`: when each window's endpoints existed | 2026-12-08 (slice 5 review) |
| E | `agent eval report` over the run records (`agent/eval-out/first-2026-12-09/runs/`, and `runs/` for the rerun) and the spend ledger: tokens, model, Athena and grader cost per answer ([agent evaluation](agent-eval.md)) | 2026-12-09 |
| GM | Cloud Monitoring `timeSeries.list` (project `lakehouse-showcase`, application-default credentials, read-only), summed over the 24 hours to 22:19 UTC, which hold all of phase 5's traffic: Pub/Sub `topic/byte_cost`, `subscription/byte_cost`, `topic/send_message_operation_count`; Cloud Storage `api/request_count`, `network/sent_bytes_count`; `gsutil ls -l` of the bucket | 2026-12-16 22:19 UTC |
| GP | Google's pricing pages, read in phase 5 slice 1 ([phase 5 design](phase5-design.md#the-verify-items-read-2026-12-16), G13-G16), and Cloud Observability's pricing page (`cloud.google.com/stackdriver/pricing`): alerting "Starting no sooner than September 1, 2027" | 2026-12-16 |
| GB | Cloud Billing: no billing export to BigQuery exists, and the console's Billing > Reports had not closed 2026-12-16 when read (slices 1-2's note; Billing lags up to a day). To be read for 2026-12-16 from 2026-12-18 | not yet |
| SA | Snowflake `SNOWFLAKE.ACCOUNT_USAGE` (connection `lhs`, session time zone UTC): `METERING_HISTORY`, `PIPE_USAGE_HISTORY`, `WAREHOUSE_METERING_HISTORY`, `METERING_DAILY_HISTORY`; `ORGANIZATION_USAGE.REMAINING_BALANCE_DAILY`. Account usage lags up to 3 hours | 2026-12-16 22:09 UTC |
| R | This repo: [showcase week](showcase-week.md), [Airflow design's "as measured"](airflow-design.md#cost), [streaming design slice 4](streaming-design.md), ADRs [0024](adr/0024-reconcile-reads-each-truth-table-once-through-its-own-copy.md), [0025](adr/0025-truth-partitions-are-registered-in-glue-not-projected.md), [0028](adr/0028-s3-server-access-logs-are-kept-as-the-cost-evidence.md) | as dated there |

To refresh: `aws sso login --sso-session lhs`, then `scripts/cost_report.sh` with the dates
you want (each run bills $0.03 in Cost Explorer requests).

## What it has cost so far

**By month, the whole organization** (C2; the management account holds the Terraform state,
CloudTrail and the budget, the member account everything else):

| Month | Member | Management | Gross | Credits | Tax | Net |
|---|---|---|---|---|---|---|
| 2026-11 (final) | $18.82 | $0.11 | $18.93 | -$18.93 | $0 | $0 |
| 2026-12, to the 8th (estimated, the 8th partial) | $4.16 | $0.05 | $4.22 | $0 | $0.08 | $4.30 |

The budget agrees: `lhs-monthly-cost` reported $4.296 actual spend for December (B). Nothing
before 2026-11-13: August to October are empty (C2).

**By stretch of work, member account** (C1, per-day gross summed):

| Days | Gross | What ran |
|---|---|---|
| 11-13 to 11-16 | $5.92 | Bronze and dbt slices built on AWS: backfills, dev builds |
| 11-17 | $6.95 | Airflow slice 4's teardown and rebuild; S3 $5.49 of it, 1.02 million Tier-1 requests (R: showcase week) |
| 11-18 to 11-24 | $3.42 | [The unattended week](showcase-week.md): seven daily runs; S3 $2.83 of it, LISTs from `reconcile` |
| 11-25 to 11-30 | $2.53 | ADR 0024 deployed 11-26 ($0.98 that day), ADR 0025 on 11-30 ($0.36) |
| 12-01 to 12-08 | $4.16 | Quiet days, four streaming windows (two on 12-03, one each on 12-05 and 12-07), slice 3's destroy and rebuild (12-07/08); the 8th partial, without phase 3 slice 4's window |
| **Total** | **$22.98** | Plus the management account's $0.16 = $23.15 |

**By service, member account, 11-13 to 12-08** (C1):

| Service | Gross | Main usage (quantity) |
|---|---|---|
| S3 | $15.51 | Tier-1 requests $14.02 (2,803,770), Tier-2 $1.47 (3,666,377), storage $0.02 |
| Glue | $3.09 | 10.02 DPU-hours (Glue 6.0, $0.308 each) |
| MSK Serverless | $1.88 | 2.444 cluster-hours $1.83, 28 partition-hours $0.04 |
| MWAA Serverless | $1.25 | 14.17 task-hours |
| Athena | $0.71 | 0.143 TB scanned |
| Cost Explorer | $0.20 | 20 API requests (the check-ins and this write-up) |
| VPC | $0.19 | 16 interface-endpoint hours $0.16, public IPv4 5.7 hours $0.03 |
| ECS Fargate | $0.11 | 2.85 vCPU-hours, 6.31 GB-hours (ARM64) |
| ECR | $0.05 | 0.456 GB-months of image storage |

S3 requests are 68% of everything, and nearly all of them were LISTs from reconciliation's
truth reads before ADRs 0024 and 0025. The work itself (Glue, Athena, Airflow, Fargate) is
$5.16 over four weeks of building, a week unattended and four streaming windows (a fifth,
phase 3 slice 4's on 12-08, had not posted; CloudTrail, see section 3).

## 1. What does a day cost?

**About $0.14 gross with the stack up and `lhs_daily` scheduled every 4 hours** (one day run,
five no-op ticks). C1, the mean of 12-01, 12-04 and 12-06: complete days after ADR 0025, with
no window, rebuild or backfill. Their totals were $0.150, $0.136 and $0.139.

| Item | Per day | Quantity per day | What it is |
|---|---|---|---|
| S3 Tier-1 requests | $0.054 | 10,701 | Mostly `reconcile`'s LISTs of truth partitions (9,819 on 12-01, R: ADR 0025), plus the day's PUTs |
| MWAA Serverless | $0.031 | 0.352 task-hours (21 task-minutes) | The day run's tasks bill while they wait on ECS and Glue (about 16 minutes), plus five no-op runs of about a minute each |
| Glue | $0.018 | 0.059 DPU-hours (212 DPU-seconds) | `lhs-bronze-day`: 181 DPU-seconds on 2 G.1X workers, 90 s, on 12-08 (G) |
| S3 Tier-2 requests | $0.014 | 34,453 | GETs and HEADs: Athena, Iceberg metadata, dbt, reconcile |
| Athena | $0.014 | about 0.003 TB | dbt's day build and reconcile; 2.01 GB scanned in 346 queries for the 12-07 day run (A) |
| ECR | $0.004 | 0.040 GB-months | The task image, stored whether or not anything runs |
| Cost Explorer | $0.003 | 0.33 requests | Looking at the bill costs money; not the pipeline |
| ECS Fargate | $0.002 | 0.059 vCPU-hours, 0.117 GB-hours | Three tasks of 0.5 vCPU and 1 GB: sim, dbt, reconcile |
| S3 storage | $0.002 | 0.065 GB-months (about 2 GB held) | All zone buckets and the access logs |
| VPC | $0.001 | 0.143 hours of public IPv4 | Each Fargate task's public address while it runs (no NAT, ADR 0032) |
| **Total** | **$0.142** | | |

**What bills whether or not anything runs:** ECR and S3 storage, about $0.006 a day ($0.17 a
month). Everything else is the runs. CloudTrail (one trail, management events) and CloudWatch
appear only as $0 free-tier lines or not at all (C1, C2).

**Unscheduled since 2026-12-09.** With phase 4's evaluation run, the owner commented out
`daily_schedule` in `terraform.tfvars` and applied: `lhs_daily` is `manual_only` and the
freshness alarm's actions are off (`daily_schedule = null`). Nothing that bills by the hour was
up (no MSK, interface endpoints, NAT or running tasks; checked read-only), so the stack now
costs only the line above, about $0.17 a month, instead of $0.14 a day. A side benefit: gold
stops changing, so the evaluation's key stays valid (ADR 0046). To resume, uncomment the line
and apply; to run one day, `start-workflow-run` on `lhs_daily`.

**How the day got here** (R, C1): the showcase week averaged $0.48 a day, $0.40 of it S3
LISTs from partition projection over six years of daily truth partitions. ADR 0024 (each
reconcile copies each truth table once) brought it to about $0.24 (11-27 to 11-29: $0.241,
$0.245, $0.242). ADR 0025 (registered partitions instead of projection) to about $0.14.
Reconciliation's S3 requests are still the largest item; the access logs below put a number
on each step's share.

## 2. What does a run cost?

### One `lhs_daily` run: about $0.125

From the quiet day above: $0.142, less the Cost Explorer requests ($0.003), the always-billed
storage ($0.006) and the five no-op ticks (5 × one billed minute × $0.088 an hour = $0.007;
the pricing page's example bills a task under a minute as a minute, D), leaves **$0.125 for
one run** that simulates, ingests, builds and reconciles one day at scale 0.1. Cross-checks
for the 12-07 day run, which ran on 12-08 at about 15:30 UTC:

- **Glue:** 181 DPU-seconds × $0.308 / 3,600 = $0.0155 (G, P); Cost Explorer's quiet-day Glue
  is $0.018.
- **Athena:** 2.01 GB scanned (dbt 1.17 GB in 300 queries, reconcile 0.84 GB in 46), $0.010 at
  $5 a TB (A, P). Cost Explorer's $0.014 a day is about 2.7 GB: Athena bills at least 10 MB a
  query, and most of dbt's queries are smaller than that.
- **S3 requests:** 11,026 Tier-1 and 31,180 Tier-2 in the access logs, $0.068, the same as
  Cost Explorer's quiet day ([below](#the-access-logs-cross-check)).

### One backfill at scale 0.1: about $0.70, from usage records

The backfill that rebuilt the stack in slice 3 (`lhs_backfill`, `as_of` 2026-12-06, scale 0.1,
2026-12-08 05:54 to 06:37 UTC, 42.7 minutes; W). Its day had not fully posted in Cost Explorer
when this was written (Glue showed $0 for 12-08), so it is built from the usage APIs:

| Item | Measured usage | Cost |
|---|---|---|
| Glue `lhs-bronze-backfill` | 2,215 DPU-seconds on 4 G.1X workers, 553 s (G) | 0.615 DPU-h × $0.308 = $0.189 |
| Glue `lhs-bronze-maintenance` | 359 DPU-seconds (G) | $0.031 |
| MWAA Serverless | 8 tasks, 2,238 task-seconds (W) | 0.622 h × $0.088 = $0.055 |
| Athena | 451 queries, 2.62 GB scanned (dbt 405 / 1.78 GB, reconcile 46 / 0.84 GB; A) | $0.013 at $5/TB, up to about $0.03 with the 10 MB minimum |
| ECS Fargate | sim 704 s, dbt 284 + 316 s, reconcile 139 s (W) | 0.40 h × (0.5 × $0.03238 + 1 × $0.00356) = $0.008 |
| S3 requests | 59,453 Tier-1, 232,704 Tier-2 (L, [below](#the-access-logs-cross-check)) | $0.297 + $0.093 = $0.390 |
| **Backfill** | | **about $0.70** ($0.69 with Athena at its scanned bytes, $0.70 at the 10 MB minimum) |

A first attempt two and a half hours earlier failed in its simulator task after 16 minutes
(the `truth_partitions.py` bug fixed in 4079411; W) and had already written 38,234 objects, so
12-08's bill will hold about $0.20 more than one backfill. A cross-check for when 12-08 posts:
`scripts/cost_report.sh --from 2026-12-08 --to 2026-12-09`.

## 3. What does streaming cost?

**About $1.46 an hour with the job running, measured** (R: streaming design, slice 4; prices
re-read 2026-12-08, P):

| Item | Per hour | Price (P) |
|---|---|---|
| MSK Serverless cluster | $0.750 | $0.75 a cluster-hour |
| Glue 6.0 streaming job, 2 DPU | $0.616 | $0.308 a DPU-hour |
| Interface endpoints, 4 × 2 AZs | $0.080 | $0.01 an endpoint-hour |
| 6 partitions | $0.009 | $0.0015 a partition-hour |
| Data in and out | under $0.01 | $0.10 a GB in, $0.05 out; 0.029 GB each way in all windows so far (C1) |
| **Total** | **$1.455** | |

- **As billed:** streaming slice 4's 94-minute window cost about $1.65 against an estimate of
  $1.58 (R). The endpoints bill each started hour, so a window just over an hour pays two.
- **All windows so far** (C1): MSK 2.444 cluster-hours for $1.83 over 12-03 ($0.46, streaming
  slices 1 and 3), 12-05 ($1.15, slice 4) and 12-07 ($0.27, the follow-up window). With the
  endpoints ($0.16) and the streaming share of Glue (about $0.57: those days' Glue less the
  usual $0.017 for the day's bronze run), streaming has cost about $2.60.
- **Phase 3 slice 4's window** (2026-12-08 16:49 to 17:11 UTC, 22 minutes) had not posted when
  this was read. Estimate: MSK 22 min × $0.75 / 60 = $0.28, endpoints one started hour × 8 ×
  $0.01 = $0.08, Glue 862 DPU-seconds over three job runs (G) × $0.308 / 3,600 = $0.074;
  **about $0.44** (an estimate; slice 4's as-built said "about $0.60", which assumed the job
  ran the whole window).
- **Endpoint hours in Cost Explorer, against CloudTrail:** endpoint hours appear only on 12-05
  (16 endpoint-hours); the 12-03 and 12-07 windows show MSK but no endpoint hours (VPC $0.002
  and $0.001 those days, the usual public IPv4) (C1). CloudTrail settles what ran (T): every
  window created its endpoints and deleted them when it closed, at 14:09 and 17:10 UTC on 12-03,
  17:57 on 12-05, 18:28 on 12-07 and 16:49 on 12-08 (phase 3 slice 4). Each time five:
  Terraform's four interface endpoints (glue, sts, logs, monitoring) and one that MSK Serverless
  creates in the VPC itself (`kafka.amazonaws.com`). So every window ran with its endpoints; the
  gap is in how or when Cost Explorer posted their hours, not in what ran, and the hourly figure
  above, which counts them, is the one to quote.

## 3b. What does an agent answer cost?

Measured in phase 4's evaluation, 2026-12-09 (E, at P's and Bedrock's list prices through the
US profile: Sonnet 4.6 $3.30 / $16.50 per MTok in / out, $0.33 cache reads):

| Setting | Per question | Median latency | Tokens in / out per question |
|---|---|---|---|
| Names only (arm 1), effort high | $0.048 | 13 s | 9,300 / 1,000 |
| Names, descriptions and metrics (arm 3), effort high | $0.053 | 11 s | 10,500 + 4,600 cached / 1,000 |
| Arm 3, effort low | $0.039 | 9 s | 8,300 + 4,300 cached / 600 |

- Athena adds about $0.0001 a question (one or two queries, each at the 10 MB minimum); the
  grader, for the two behaviour questions, $0.0025 each.
- The whole evaluation (pilot, three arms and the low-effort comparison, 163 answers) cost
  $7.45, under the owner's $15 cap.
- **Snowflake's Cortex Analyst on the same questions** (slice 5, 2026-12-09, ADR 0047): $0.202 a
  question at list price. That is 0.067 Enterprise credits a message at $3.00, plus seconds of
  warehouse time (`LHS_WH`, which this page took for an X-Small; it is an adaptive warehouse,
  billed per query, found 2026-12-16: section 3c), five times our agent at the same model (Sonnet 4.6). It ran on trial
  credit: $8.08 for 40 questions, against the owner's $12 cap. The AWS side, Snowflake's
  cross-region reads of gold from us-west-2, cost cents
  ([agent evaluation](agent-eval.md#cortex-analyst-on-the-same-questions-slice-5-2026-12-09)).
- **At other volumes (estimate):** at arm 3's low-effort $0.039, 100 questions a day is about
  $3.90 a day, $120 a month, nearly all Bedrock tokens. Nothing bills while the agent is idle:
  it runs locally, and Bedrock and Athena charge per request.

## 3c. What does the GCP path cost? (phase 5)

Phase 5 ([design](phase5-design.md), ADRs 0048-0054) ran on one day, 2026-12-16: two replayed
landing days (2026-11-04, 2,225 messages; 2026-11-05, 2,438), the probes, and slice 3's two
alert drills. **Cloud Billing had not closed the day when this was read** (GB), so the Google
figures are usage measured by Google's own metrics (GM) at list prices (GP). They are gross,
before free tiers, unless a line says otherwise. Snowflake's are its metering (SA), on trial
credit at $3.00 a credit (Enterprise, AWS US East 2, as in [3b](#3b-what-does-an-agent-answer-cost)).

| Item | Measured usage, 2026-12-16 (GM, SA) | List price (GP) | Cost |
|---|---|---|---|
| Pub/Sub publish | 4,667 messages accepted, 2.09 MB (`byte_cost`, which counts each request's 1 KB minimum); 2 refused at publish | $40/TiB, first 10 GiB a month free | $0.00008 gross, $0 after the free tier |
| Pub/Sub pull subscriptions (Snowflake's notifications, the dead-letter subscription) | 0.08 MB | as above | $0 |
| Pub/Sub export subscriptions (BigQuery, Cloud Storage) | 2.96 MB to BigQuery (4,664 rows, plus 6 failed attempts of the dead-letter probes), 1.59 MB to Cloud Storage | $50/TiB, **no free tier** | **$0.0002** |
| Cloud Storage | 11 Avro files, 1.71 MB stored; reads by Snowflake | $0.02/GB-month; Class A $0.005 per 1,000; free tier 5 GB-months and 5,000 Class A | $0.00003 a month; $0 |
| Egress, Cloud Storage to Snowflake on AWS | 2.02 MB (`ReadObject` bytes sent) | $0.12/GiB, first 100 GB a month free | $0.0002 gross, $0 |
| BigQuery | about 5 MB stored; `gcp check` queries (10 MB minimum each) | storage first 10 GiB free, queries first 1 TiB a month free | $0 |
| Cloud Monitoring | 2 alert policies, 1 email channel; metrics read through the API | alerting not charged before 2027-09-01; Google Cloud metrics free to ingest; first million time series read free | $0 |
| **Google, all of phase 5** | | | **about $0.0005 gross, about $0.0002 after free tiers** |
| Snowpipe | 0.0000059 credits for 1.70 MB in 9 files, slices 1-3 (the drill's file had not posted) | 0.0037 credits per GB, no per-file charge | $0.00002 |
| Snowflake warehouses | 0.434 credits on 2026-12-16 to 22:00 UTC: `LHS_WH` 0.313 (`sf setup`, `gcp check`, probes, `sf gcp-reload`, the stall drill's polling), `COMPUTE_WH` 0.122 (reading `ACCOUNT_USAGE` for this page, on Snowflake's default warehouse, a standard X-Small whose auto-suspend `SHOW WAREHOUSES` gives as 300 s); 0.424 billed after the cloud-services adjustment | $3.00 a credit | **about $1.30** |

What this says:

- **The ingestion itself is free at this size:** Google's whole bill for moving 4,667 messages
  into two warehouses on two clouds is a fraction of a cent, and Snowpipe's is two thousandths
  of a cent. The BigQuery and Cloud Storage subscriptions are the only lines with no free tier.
- **The cost is warehouse time around it,** and most of that is people looking: checks,
  set-up, reading the bill. Two findings from it, the first since corrected: `gcp stall-drill`
  first polled Snowflake every 30 s, and this page estimated that it kept `LHS_WH` up for its 28
  minutes (about 0.47 credits, $1.40, from an X-Small's 1 credit an hour and a 60 s
  auto-suspend). **That estimate rested on a wrong premise.** `LHS_WH` is an adaptive warehouse,
  billed per query with no idle time and no per-resume minimum (found in slice 4, 2026-12-16:
  see "Correction" below). Measured from `QUERY_METERING_HISTORY`, the drill's 63 queries as
  `LHS_GCP_CHECK` (21:50-22:19 UTC) used **0.035 credits, about $0.10**. The drill's change to a
  5-minute poll is harmless, but it saved little. And reading `ACCOUNT_USAGE` on `COMPUTE_WH`
  cost 0.12 credits, because that standard warehouse runs until it auto-suspends: read the bill
  on `LHS_WH`.
- **The trial:** $390.45 of $400 left on 2026-12-16 (SA), about $9.55 used since sign-up,
  nearly all of it phase 4's Cortex evaluation. It ends about 2027-01-08.

**Correction (2026-12-16, slice 4): `LHS_WH` is an adaptive warehouse.** `snowflake/sql/20_objects.sql`
creates it as `WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60`, and phases 4 and 5 costed it that way
(a 60 s minimum per resume, 1 credit an hour while up). `SHOW WAREHOUSES` gives it `type =
ADAPTIVE`, with no size and no auto-suspend. Snowflake's adaptive warehouses bill each query for
the compute it uses, with no idle time (Snowflake's "Adaptive Warehouses" page, read 2026-12-16;
generally available since 2026-06-16, Enterprise edition). How it came to be adaptive:
`ACCOUNT_USAGE.QUERY_HISTORY` shows `sf setup objects` running the standard `CREATE WAREHOUSE`
statement (2026-12-09 18:35:23 UTC) and no `ALTER WAREHOUSE` or `SYSTEM$BULK_UPDATE_WH` since,
and per-query metering starts at that same second; the warehouses Snowflake made at sign-up
(`COMPUTE_WH` and two others) are standard. So the account created it adaptive in place of the
standard warehouse the statement asked for: the documented default (`WAREHOUSE_TYPE`, default
`STANDARD`) wasn't what this trial did. Measured, over the 447 queries metered by 2026-12-16
(`QUERY_METERING_HISTORY`): median 0 compute credits a query, 90th percentile about 0.006, the
largest 0.021. What changes: every "minute's minimum" on this page and in ADRs 0047, 0052 and
0054 is an overestimate for `LHS_WH` (it still holds for a standard warehouse, and for a rebuilt
account if Snowflake creates it standard); the totals measured from metering are unaffected.

**While idle, nothing bills by the hour.** No function, no Dataflow job, no cluster: the topic
and subscriptions charge per byte moved, and an idle topic moves none. What remains is storage:
the Avro files (deleted after 30 days), BigQuery's few MB (inside its free 10 GiB) and
Snowflake's table (a few MB at $23 a TB-month). **Under a cent a month.** From 2027-09-01 at the
earliest, Cloud Monitoring starts charging for alerting: $0.35 a month per metric reference
(two here, $0.70) plus $0.50 per million points the conditions return: evaluated every 30 s,
the stall condition's three series return about half a million points a month, so **about $1 a
month** for the two policies (an estimate). So, unlike streaming (ADR 0029), the GCP path can stay up between demos.

**At other volumes (estimate):** the published bytes set the cost. At 1 GB of messages a day
(about 2 million transactions, at the 450 bytes a message measured here), the two export subscriptions move 2 GB a day, 60 GB a month:
60 / 1,024 TiB × $50 = **$2.93 a month**; publishing is $40/TiB on what passes the free 10 GiB,
$0.78; egress to Snowflake on AWS 30 GB, inside the free 100 GB; Snowpipe 30 GB × 0.0037 =
0.11 credits, $0.33. **About $4 a month,** where Dataflow streaming (ADR 0050's answer at
volume) would bill its workers by the hour whatever the volume.

**The freshness function (slice 4, ADR 0055; measured 2026-12-17).** One run an hour reads
three clouds. Snowflake's side, from `ACCOUNT_USAGE.QUERY_HISTORY` and
`QUERY_METERING_HISTORY` for user `LHS_FRESHNESS` (SA): the first run, over a table it hadn't
read, used **0.031 credits** of compute ($0.09); each later run over unchanged data was answered
from the result cache, **0 compute and about 0.00004 credits** of cloud services (11 hourly runs
from 06:17 to 16:17 UTC: 0.00004 on average, 0.00007 at most). The query never varies between
runs, which is what lets the cache answer it. A day that changes the table (a replay) makes the
next run compute again, about 0.03 credits. So, idle, **about 0.001 credits a day ($0.003, about
$0.09 a month)**, plus about $0.09 per replayed day. Cloud services are billed here rather than
absorbed: Snowflake waives them only up to 10% of the day's compute, and idle days have none.
Google's side (GM), measured over the 16 runs to 17:05 UTC: each request 3-8 s (median about
6.8 s) on 512 MiB; BigQuery 16 jobs, 30 MB billed (the 10 MB minimum on three; 13 were cache
hits, billed nothing); one scheduler job; an image of 70 MB in Artifact Registry (with a 68 MB
build cache); two builds. A month at this rate is about 720 requests and 5,000 s of
instance time: every line sits inside the free tier Google publishes for it (Cloud Run requests
and instance time, Cloud Scheduler's three jobs per billing account, Artifact Registry's
0.5 GB, BigQuery's 1 TiB of queries, Cloud Build's build minutes). **These free tiers were
not re-read from Google's price pages for this paragraph:** confirm the day's line in Cloud
Billing (GB) when 2026-12-17 closes. **So the function costs about a dime a month, nearly all of
it Snowflake's cloud services;** from 2027-09-01 its alert policy adds about $0.35-0.50 a
month to the alerting estimate above. It is the one thing in the GCP path that runs on a
clock, so "While idle, nothing bills by the hour" above holds for everything but it, and it
costs cents.

**The Beam pipeline on Dataflow (slice 5, ADR 0053; measured 2026-12-18).** Two jobs, from
each job's own service metrics (the Dataflow API's `TotalVcpuTime`, `TotalMemoryUsage`,
`TotalPdUsage`, `TotalSeCuUsage`), at the list prices the design read (Iowa's table; [G24] in
the phase 5 design). Cloud Billing had not closed the day.

| Job | Usage | Cost |
|---|---|---|
| `lhs-spend-20261218-171520` (failed: no capacity in us-west1-b, no VM ever ran) | 0.018 Streaming Engine units | $0.0016 |
| `lhs-spend-20261218-191640` (19:16-20:03 UTC, one `n1-standard-1` in us-west1-a) | 2,587 vCPU-seconds (0.72 h × $0.069 = $0.050); 2.70 GiB-hours of memory ($0.0096); 21.6 GB-hours of disk ($0.0012); 0.150 Streaming Engine units ($0.013); 8.4 MB through Streaming Engine | $0.074 |
| **Both** | | **about $0.075** |

Around them, all under a hundredth of a cent: 3,316 streaming inserts into BigQuery (a few
MB), the day's 1,661 messages delivered once more (to `lhs-transactions-beam`) and to the
tracking subscription, and the staged wheel in the bucket. **The job did its work in under five
minutes** (worker up at 19:18, every row written by 19:21); the other 40 minutes of the worker
were spent waiting for the check and the owner's OK to drain. That is the whole lesson of
ADR 0053's window: a streaming job bills for being up, about $0.10 an hour for this smallest
worker, whatever it reads. Always on, the same job would be about **$60 a month** (720 hours
at the worker's $0.082 an hour plus its 30 GB disk; Streaming Engine units on top, by volume):
why Dataflow stays out of the main path (D3 in the phase 5 design).

## The access logs cross-check

S3 server access logs for 2026-12-08 (L, ADR 0028), every zone bucket, downloaded at about
17:40 UTC and split by time and by the requesting role. Delivery is best effort and can take
hours, so the evening's streaming window was not yet in them and is left out; the day run and
the backfill, hours earlier, were.

**The 12-07 day run** (15:25 to 16:15 UTC; leaving out 672 `lhs-motherduck` GETs and 55 of
the owner's, which aren't the pipeline):

| Requests | Logs, the run | Cost Explorer, quiet-day mean (C1) |
|---|---|---|
| Tier-1 (PUT, POST, COPY, LIST) | 11,026: 9,928 LISTs, 1,098 writes | 10,701 |
| Tier-2 (GET, HEAD) | 31,180 | 34,453 |
| Cost | $0.055 + $0.012 = $0.068 | $0.068 |

The logs and the bill agree within 3% (Tier-1) and 10% (Tier-2), so the quiet day's S3 cost
is the run's. **`reconcile`'s LISTs of the truth bucket are 9,727 of the run's 11,026 Tier-1
requests** ($0.049, 39% of the whole run), against ADR 0025's 9,819 on 12-01. Its GETs of
truth (9,578) and gold (5,157) are another $0.006. dbt's 15,421 GETs of the lakehouse bucket
are most of the rest.

**The backfill** (05:50 to 06:40 UTC):

| Who | Requests |
|---|---|
| `lhs-simulator-writer` | 19,117 PUTs: about 9,500 landing files and 9,500 truth files for six years of days |
| `lhs-bronze` | 191,534 GETs and 9,586 LISTs of landing (reading each file's footer and columns), 9,621 PUTs and 9,602 LISTs in the lakehouse bucket |
| `lhs-dbt`, `lhs-reconcile` | 25,334 and 4,852 GETs of the lakehouse, 10,067 truth LISTs, 9,640 truth GETs |
| **All** | **59,453 Tier-1 ($0.297) and 232,704 Tier-2 ($0.093): $0.39** |

S3 requests are the backfill's largest item, more than Glue. The failed attempt at 03:22 had
already put 38,234 objects ($0.19) before it stopped.

## 4. What would it cost if...

**Every figure in this section is an estimate.** Each starts from the measured unit costs
above and shows its arithmetic; the assumptions are the part to challenge.

### E1. Scale 1 (ten times the data), daily: about $0.36 a day, $11 a month

| Item | Today (measured) | Assumption | Scale 1 |
|---|---|---|---|
| S3 requests | $0.068 | LISTs follow partitions, not rows (ADR 0025), so unchanged; GETs grow with files read, say up to ×2 | $0.08 |
| S3 storage | $0.002 | ×10 | $0.015 |
| Athena | $0.014 | ×10: the full-history models scan everything (upper bound) | $0.135 |
| Glue | $0.018 | ×3: the 90-second job is mostly start-up; ten times the rows at 2 workers | $0.054 |
| ECS Fargate | $0.002 | sim ×10 (2 to about 20 minutes), dbt and reconcile wait on Athena ×2 | $0.01 |
| MWAA Serverless | $0.031 | task-minutes follow wall time: about 21 to 45 | $0.066 |
| ECR | $0.004 | unchanged | $0.004 |
| **Day** | **$0.14** | | **about $0.36** |

So ten times the data costs about 2.6 times as much, and Athena becomes the largest item. A
scale 1 backfill, on the same assumptions (Glue ×5, Athena ×10, the sim task about two hours):
Glue 0.615 DPU-h × 5 × $0.308 = $0.95, Athena $0.13, Fargate $0.04, Airflow about 2.6 task-hours
× $0.088 = $0.23, and S3 requests: the files per day grow less than the rows, so say ×2 = $0.78.
**About $2.10.**

### E2. The daily chain run every hour: about $3.00 a day, $91 a month

24 runs × $0.125 (measured per run) = $3.00 a day; × 30.4 days = $91. The per-run cost doesn't
shrink with hourly batches of an hour's data, because it is mostly floors: about 350 Athena
queries at a 10 MB minimum each (3.5 GB, $0.018, however little they read), Glue's 1-minute
minimum and start-up (D), Airflow's per-task minutes, and reconcile's ~9,800 LISTs, which
follow partitions, not rows.

The variant a team would actually run: hourly ingestion and builds, reconcile once a day.
Reconcile's share of a run is about $0.06 (9,819 LISTs × $0.005 / 1,000 = $0.049, plus its
Athena, Airflow and Fargate minutes), so 23 × $0.065 + 1 × $0.125 = **about $1.62 a day, $49
a month**.

### E3. Streaming always on: about $1,060 a month

$1.455 an hour (measured, above) × 730 hours = $1,062 a month: MSK $547.50, Glue $449.68,
endpoints $58.40, partitions $6.57. Forty-two times the $25 budget, which is why streaming runs
in windows (ADR 0029).

### E4. Lake Formation everywhere and KMS on every bucket: about $5 to $8 a month

- **Lake Formation:** $0. Permissions, tags and their enforcement by Athena and Glue are at no
  charge (D); the Data Catalog's first million objects and requests are free (D). The hybrid
  mode on `lhs_gold_pii` since slice 3 shows no Lake Formation line in Cost Explorer (C1). The
  cost is operational (grants, opt-ins, tags that dbt has to reapply), not on the bill.
- **SSE-KMS with customer managed keys:** $1 a key-month (P). One key per zone bucket (landing,
  lakehouse, truth, ops, airflow; the access-log bucket stays SSE-S3, which log delivery
  requires, ADR 0028) = **$5 a month**, more than the daily pipeline. Requests at $0.03 per
  10,000 (P): without S3 Bucket Keys, each object PUT and GET calls KMS (LISTs don't); the quiet
  day's 34,453 GETs and HEADs (C1) plus the run's 1,098 writes (L), about 35,500 × $0.000003 =
  $0.107 a day, **up to $3.20 a month**. With Bucket Keys, up to
  99% fewer (D), so cents. KMS's free tier was not checked, so this is an upper bound.

### E5. The always-on choices the design avoided

- **MWAA provisioned, `mw1.micro`:** $0.29 an hour (P) × 730 = **$211.70 a month**, for an
  orchestrator that runs about 21 task-minutes a day. MWAA Serverless bills those minutes:
  21 task-minutes × 30.4 days = 10.6 task-hours × $0.088 = about $0.95 a month (C1, P).
- **A NAT gateway** instead of no NAT for Fargate and endpoints for Glue: $0.045 an hour (P) ×
  730 = **$32.85 a month** plus $0.045 a GB (ADR 0032).

## The production answer

The showcase and production differ in ways that change the bill, and they should be quoted
apart:

| | Showcase | Production |
|---|---|---|
| Uptime | Up for slices and demos, destroyed after (ADR 0012); streaming in windows (ADR 0029) | Always up, at least two environments (dev and prod) |
| What dominates | Per-request and per-run floors (S3 LISTs, Athena's 10 MB minimum, Glue start-up) | Data volume: Athena bytes scanned, Glue DPU-hours, storage |
| Orchestration | MWAA Serverless, about $1 a month | The same fits; teams with many DAGs or plugins often stay on provisioned MWAA (E5) |
| Streaming | $1.46 per window-hour | E3, or provisioned MSK and a sized consumer, priced against the latency the business needs |
| Encryption | SSE-S3 | SSE-KMS with Bucket Keys (E4), about $5 a month in keys |
| Evidence | Access logs kept 14 days (ADR 0028), Cost Explorer by hand | A Cost and Usage Report in Athena, budgets per environment, anomaly detection |
| Billing access | Read-only in the member account; the management account only through its admin role | A billing read-only permission set in the management account |

The interview line: **"It costs about fourteen cents a day to keep a lakehouse with a scheduler,
Spark, dbt and a daily reconciliation running, because almost nothing in it bills while idle:
storage, pennies a month. The expensive things are the ones that bill by the hour, so streaming
runs in windows. At this size the cost is in per-request floors, not data, so you find it with
access logs, not with a calculator."**

## The cost decisions, in one place

- **Disposable infrastructure** (ADR 0012): the `lakehouse` root is destroyed after demos; the
  data is regenerable from the simulator's seed.
- **MWAA Serverless, not provisioned** (ADR 0021): about $1 a month against $212 (E5).
- **No NAT** (ADR 0032): Fargate tasks get public IPs ($0.005 an hour each while running), Glue
  reaches the VPC through interface endpoints only while a window is open.
- **Streaming in windows** (ADR 0029): $1.46 an hour while open, $0 between.
- **The GCP path without anything hourly** (ADR 0050): export subscriptions and Snowpipe
  auto-ingest, no function or Dataflow, so it bills per byte and can stay up ([§3c](#3c-what-does-the-gcp-path-cost-phase-5)).
- **The truth-read fixes** (ADRs 0024, 0025): reconcile copies each truth table once, and
  truth partitions are registered instead of projected; the day went from $0.48 to $0.14.
- **Access logs as the cost evidence** (ADR 0028): about $0.02 a month, and they found the
  above.
- **The budget:** `lhs-monthly-cost`, $25 a month in the management account, emails at 50% and
  100% actual and 100% forecast (`terraform/org/budget.tf`). It counts credits (B:
  `IncludeCredit` is true), so in November it saw about $0.
- **Cost allocation tags** `project` and `root`, activated 2026-12-07 (slice 1).

## Unit prices

From the AWS Price List API for `us-west-2`, read 2026-12-08 (P). Each matches the rate Cost
Explorer charged (cost ÷ quantity in C1).

| Usage type | Price |
|---|---|
| S3 Tier-1 requests (PUT, COPY, POST, LIST) | $0.005 per 1,000 |
| S3 Tier-2 requests (GET and others) | $0.0004 per 1,000 |
| S3 Standard storage, first 50 TB | $0.023 per GB-month |
| Glue ETL, Glue 6.0+ (`ETL-DPU-Hour-Gen2`) | $0.308 per DPU-hour (older versions $0.44; Flex $0.29) |
| Athena | $5.00 per TB scanned |
| MSK Serverless | $0.75 per cluster-hour, $0.0015 per partition-hour, $0.10 per GB in, $0.05 per GB out |
| MWAA Serverless, AWS-managed tasks | $0.088 per task-hour |
| MWAA provisioned, micro environment | $0.29 per hour |
| Fargate ARM64 | $0.03238 per vCPU-hour, $0.00356 per GB-hour |
| VPC interface endpoint | $0.01 per endpoint-hour (per AZ) |
| Public IPv4, in use | $0.005 per hour |
| NAT gateway | $0.045 per hour, $0.045 per GB processed |
| ECR storage | $0.10 per GB-month |
| KMS | $1 per customer managed key-month, $0.03 per 10,000 requests |
| Cost Explorer API | $0.01 per request |

## The data's limits

- **Tags cover 2026-12-07 onward, and barely.** `project` and `root` were activated at 21:41
  UTC on 12-07; Cost Explorer shows $0.038 tagged `lakehouse` that day and everything but the
  Cost Explorer requests tagged on 12-08 (C1). Before that, the member account itself is the
  boundary: it holds only this project, so its whole bill is the lakehouse. `root` grouping
  adds nothing yet, since only `lakehouse` runs in the member account; it will matter if
  another root ever does. The member account may group by the tags but not list them
  (`ListCostAllocationTags`: "Linked account doesn't have access to cost allocation tags").
- **The bill lags.** Every December day is still flagged `Estimated` (C1); 12-08 was partial
  when read (no Glue, no MSK yet); the backfill and slice 4's window are therefore built from
  usage APIs, not the bill.
- **Credits hid November.** The promotional credits matched usage to the cent every November
  day ($18.93), then stopped: none in December, and `get-account-plan-state` reports a `PAID`
  plan with $0 remaining (B). The credits' original amount and kind aren't visible to these
  read-only calls. The budget counts credits, so it showed $0 for November.
- **Some things bill by the hour or month whatever the use:** MSK cluster-hours and interface
  endpoints (each started hour) while a window is open; ECR and S3 storage per GB-month; public
  IPv4 per hour in use; a KMS key per month (E4).
- **Free tiers and $0 lines:** CloudTrail's first trail and CloudWatch's free tier show as $0
  or not at all. At production volume they bill.
- **Cost Explorer rounds and charges.** Amounts are shown to three decimals; each API request
  is $0.01 and appears on the bill ($0.20 so far, this page included).
- **The management account** ($0.16 to date: S3 for the state bucket, CloudTrail's delivery,
  Cost Explorer) has no read-only permission set. Its figures (C2) were read with
  `lhs-mgmt-admin`, using read calls only.
