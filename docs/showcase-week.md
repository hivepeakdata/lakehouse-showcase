# The showcase week: hiccup log

Airflow build slice 5 ([docs/airflow-design.md](airflow-design.md)): `lhs_daily` on MWAA
Serverless, scheduled and left alone for seven days. This file records every retry, failure,
alert and manual look during the week, with times (UTC), causes and whether it healed by itself.
Sources: the `/aws/events/lhs-airflow` events (every failure, retry and dropped tick), the
workflow's run and task lists, the `done/` markers in `s3://lhs-<acct>-ops/airflow/`, and the
alert emails, which the owner reports.

## Launch

| | |
|---|---|
| Scheduled at | 2026-11-17 23:12:39 UTC (`terraform apply`, owner's OK: 1 added, 3 changed, 1 destroyed; `plan` empty afterwards) |
| Schedule | `0 */4 * * *` (`daily_schedule` in the owner's `terraform.tfvars`); the freshness alarm's actions turned on with it |
| Image | `sha256:478977ebce71a5253eb9f535f085bbc4c07078162a9324bd7d03de21d80f6e26`, built from 767536a (the commits since are docs only) |
| Scale | 0.1 |
| History | slice 4's rebuild: `lhs_backfill` to 2026-11-12, then 11-13 to 11-16 by four manual `lhs_daily` runs; `done/` at 2026-11-16 |
| Alerts | SNS subscription confirmed (checked at launch); freshness alarm in OK at launch (11-16 was done at 15:55 UTC) |

**What the week should look like:** the first tick (2026-11-18 00:00) takes 2026-11-17, and each
day's first tick takes the day before, so the seven markers are `done/2026-11-17` to
`done/2026-11-23`, written on 11-18 to 11-24. The other five ticks a day skip at `resolve_day`
(about a minute each). 2026-11-22 is a Sunday, so the run on 11-23 also runs `dbt_maintain`. No
first of the month falls in the week, so `lhs-bronze-maintenance` doesn't run (bronze D6: monthly).

**Hands off:** nothing is changed on the stack during the week. Check-ins are read-only (the
`lhs-showcase-readonly` profile) and are recorded below as manual looks.

## Days

| Day processed | Run started | `done/` written | Duration | `reconcile` | Notes |
|---|---|---|---|---|---|
| 2026-11-17 | 2026-11-18 03:13 (`KzpgnmcZjhhi0k6`) | 03:28:52 | 16 min 35 s | Passed | Every task first attempt: `resolve_day` 10 s, `sim` 1 min 58 s, `bronze` 2 min 12 s, `dbt_day` 4 min 31 s, `reconcile` 2 min 39 s, `mark_done` 9 s; both maintenance gates skipped (Tuesday) |
| 2026-11-18 | 2026-11-19 03:13 (`KYBkN12AlQ6S1oI`) | 03:28:58 | 16 min 44 s | Passed | First attempts: `resolve_day` 13 s, `sim` 2 min 4 s, `bronze` 2 min 7 s, `dbt_day` 4 min 30 s, `reconcile` 2 min 34 s, `mark_done` 9 s; gates skipped (Wednesday) |
| 2026-11-19 | 2026-11-20 03:13 (`4Otw8jLsggQXk20`) | 03:29:26 | 17 min 13 s | Passed | First attempts: `resolve_day` 13 s, `sim` 1 min 50 s, `bronze` 2 min 7 s, `dbt_day` 5 min 5 s, `reconcile` 2 min 45 s, `mark_done` 9 s; gates skipped (Thursday) |
| 2026-11-20 | 2026-11-21 07:13 (`jOm1FhkAEpa2j3v`), the second try | 07:28:24 | 16 min 14 s | Passed | The 03:13 run (`OaR5Dc9rqK6ETl2`) failed at `dbt_day` (see Hiccups); the next tick redid the day whole, every task on its first attempt: `resolve_day` 10 s, `sim` 1 min 57 s, `bronze` 2 min, `dbt_day` 4 min 13 s, `reconcile` 2 min 27 s, `mark_done` 9 s; gates skipped (Friday) |
| 2026-11-21 | 2026-11-22 03:13 (`2UX37BkmPOhoSvG`) | 03:28:46 | 16 min 33 s | Passed | First attempts: `resolve_day` 11 s, `sim` 1 min 51 s, `bronze` 1 min 49 s, `dbt_day` 5 min 2 s, `reconcile` 2 min 26 s, `mark_done` 9 s; gates skipped (Saturday) |
| 2026-11-22 | 2026-11-23 03:13 (`yL4GTQG1VgoSHCJ`) | 03:29:37 | 23 min 27 s (16 min 25 s to the marker) | Passed | Sunday: first attempts, `resolve_day` 10 s, `sim` 1 min 58 s, `bronze` 2 min 1 s, `dbt_day` 4 min 54 s, `reconcile` 2 min 38 s, `mark_done` 10 s; then `dbt_maintenance_due` passed and `dbt_maintain` ran 5 min 30 s (after the marker, by design), every table's data guard OK (rows and checksums unchanged; e.g. `transactions_versions` 90 to 83 data files, 28 delete files to 0); `bronze_maintenance_due` skipped (not the 1st) |
| 2026-11-23 | 2026-11-24 03:13 (`gmF2mnFdEKbZH3q`) | 03:28:43 | 16 min 25 s | Passed | First attempts: `resolve_day` 9 s, `sim` 1 min 38 s, `bronze` 2 min 6 s, `dbt_day` 4 min 48 s, `reconcile` 2 min 40 s, `mark_done` 9 s; gates skipped (Tuesday). The seventh marker: the week is complete |

## The week in brief

- **Seven days, seven markers, no manual action.** `done/2026-11-17` to `done/2026-11-23`,
  written 11-18 to 11-24 at 03:28-03:30 UTC, except 11-20's, written at 07:28 on 11-21 by the
  next tick after a failed run. 42 scheduled runs, 41 succeeded (7 day runs plus 34 no-op skips
  after `resolve_day`), 1 failed.
- **`reconcile` passed every day it ran.** The only failure was before it: the service
  dispatched `dbt_day` twice on 11-21 (see Hiccups), and D4's outer retry redid the day 4 hours
  later. One alert email, one per failure, as designed. The freshness alarm stayed OK all week.
- **The Sunday maintenance ran** on the run that took 11-22, after the marker, with every data
  guard OK. Bronze maintenance correctly didn't run (no 1st of the month).
- **Cost:** $3.38 gross for 11-18 to 11-24 (11-24 still partial in Cost Explorer), about $0.48 a
  day, 84% of it S3 LIST requests from `reconcile`'s truth queries (found after the week). The account's promotional credits net
  all of it to $0. Within the $25 budget at 14%. Detail in the design doc's Cost section.

## Hiccups

Retries, failures, alerts and dropped ticks, from the event log and the emails.

| Time (UTC) | What | Cause | Healed by itself? |
|---|---|---|---|
| (none to 2026-11-21 03:19) | `/aws/events/lhs-airflow` holds no events from launch to here: no failures, retries or dropped ticks | | |
| 2026-11-21 03:19:52-03:21:15 | Run `OaR5Dc9rqK6ETl2` (day 2026-11-20): **`dbt_day` failed (all attempts)**, `Task Failed` and `Workflow Run Failed` at 03:23:20 in `/aws/events/lhs-airflow`; `reconcile`, `mark_done` and the gates UPSTREAM_FAILED, no `done/2026-11-20`. **One alert email arrived** (owner: 2026-11-20 8:23 PM local, UTC-7, = 03:23 UTC 11-21), as designed: one email per failed task, none for the run's `Workflow Run Failed` | **A duplicate dispatch by MWAA Serverless, not the pipeline.** The service started `dbt_day` on two workers about 5 s apart. The one logged as attempt 1 (03:19:56) started ECS task `1b844612…` and dbt began normally. The one logged as attempt 2 (03:19:52) tried to mark the task instance running, got "TI was not in a state where it could be marked as running" (`invalid_state`, previous state `running`) and exited with a `ServerResponseError` at 03:19:58. That failed attempt 2 of 2 (`retries: 1`), so the task instance was FAILED; at 03:21:05 the server told attempt 1 "the task shouldn't be running anymore", and its process was killed at 03:21:15 (dbt had created the eight staging views and started the copy tests; no silver or gold write had begun). No `Task Up For Retry` event: no real retry happened, and the 120 s `retry_delay` never applied. Sim and bronze had succeeded first time | **Yes.** No manual action: the 07:13 tick resolved 2026-11-20 again (no marker) and redid the day whole, passing `reconcile` (D4's outer retry, as designed). Day 4's marker was written at 07:28 instead of 03:29, on the same calendar day |

## Manual looks

| Time (UTC) | Who | What was looked at | Action taken |
|---|---|---|---|
| 2026-11-17 23:13 | Claude (read-only) | Launch check: both workflows' trigger modes, the alarm's state and actions, the `lhs_daily` schedule | None |
| 2026-11-18 21:20 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs and task instances, `/aws/events/lhs-airflow`, the skip reasons in `/lhs/airflow`, the alarm, Cost Explorer (gross daily cost by service, S3 by usage type), objects written per bucket during the 03:13 run (a LIST of each bucket) | None |
| 2026-11-20 18:20 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs (all 12 since the last look SUCCESS, at :13 past as before) and the two day runs' task instances, `/aws/events/lhs-airflow` (empty), the alarm (OK since 11-17), Cost Explorer (gross daily cost by service, S3 by usage type) | None |
| 2026-11-21 18:53 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs (one FAILED), `/aws/events/lhs-airflow` (two events), the failed run's task instances, the two `dbt_day` attempt logs in `/lhs/airflow`, the dbt container log in `/lhs/ecs/dbt`, `ecs describe-tasks` for the stopped task (already gone), the redo run's task instances, Cost Explorer | None |
| 2026-11-22 19:00 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs (all SUCCESS since the last look), `/aws/events/lhs-airflow` (nothing new), the day run's task instances, the alarm (OK), Cost Explorer (gross daily by service) | None |
| 2026-11-23 23:41 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs (all SUCCESS since the last look), `/aws/events/lhs-airflow` (nothing new), the Sunday run's task instances, the `dbt_maintain` guard lines in `/lhs/ecs/dbt`, the alarm (OK), Cost Explorer (gross daily by service) | None |
| 2026-11-24 22:44 | Claude (read-only), at the owner's check-in | `done/` markers, `lhs_daily` runs (all SUCCESS since the last look), `/aws/events/lhs-airflow` (nothing new), the last day run's task instances, the alarm (OK), Cost Explorer (the week's gross daily cost by service, and the month's usage against credits) | None |

## Observations during the week

- **The ticks fire at 13 minutes past, not on the hour.** `0 */4 * * *` gave runs at 23:13
  (30 s after the apply), 03:13, 07:13, 11:13, 15:13 and 19:13 UTC: every 4 hours, but phased
  from the schedule's update, not at 00:00, 04:00 and so on. The 23:13 run skipped (11-17 not
  over); the first tick after midnight, at 03:13, took 11-17. So each day completes at about
  03:30 UTC. Harmless for the week (one day per day either way); the cause is the service's,
  and is worth checking against the MWAA Serverless docs before it's written up. (Slice 3's
  `*/10` runs did fall on the minute: 16:30, 16:50, 17:10.)
- **S3 requests dominate the running cost, far above the design's estimate.** Cost Explorer
  (gross, before the account's promotional credits, which net every service to $0) shows 11-18
  so far at $0.46, of which S3 is $0.40: 76,727 Tier-1 requests ($0.38) and 44,483 Tier-2. The
  design estimated S3 at $0.005 a day. The run itself wrote only about 770 objects (about 300 in
  the lakehouse bucket, 460 in ops, a handful in landing and truth), so most Tier-1 requests are
  probably LISTs (Athena and Iceberg planning, the Glue job, dbt). Cost Explorer can't split by
  bucket without tags or a CUR; to watch over the next days. At this rate the week is about
  $3, still well within the $25 budget. (11-17's $6.95, S3 $5.49 from 1.02 M Tier-1 requests,
  is slice 4's teardown-and-rebuild, not the week.)
- **The daily cost is steady at about $0.47 (gross),** almost all of it S3 requests. Cost
  Explorer, gross before credits: 11-18 $0.488, 11-19 $0.468, 11-20 $0.46 (estimated, with
  only that day's 03:13 run in it). S3 is $0.402 each day: 76,771, 76,758 and 76,787 Tier-1
  requests ($0.384) plus about 45,000 Tier-2. The count is nearly identical day to day and
  already complete on 11-20 after one run, so it comes with each day's run (the five no-op runs
  only list `done/`). The rest is small and close to the design: MWAA Serverless $0.023-0.030,
  Glue $0.018 (estimated $0.03), Athena $0.014, ECS $0.002, ECR $0.001, VPC $0.0006 (the
  tasks' public IPv4), Cost Explorer's own API $0.02 on the day of the first look. Projected
  week: about $3.30, about 13% of the $25 budget. Which step issues the ~77,000 Tier-1
  requests isn't visible without S3 request metrics or CloudTrail data events (neither is on);
  to look into after the week, read-only.
- **One duplicate dispatch by the service in four days** (11-21, above). It is the kind of
  failure D4's design exists for: the task retry didn't help (the duplicate consumed it), but
  the missing marker made the next tick redo the day, 4 hours later, with no one acting. Worth
  noting for the write-up: with `retries: 1`, a spurious failed attempt leaves no real retry;
  `retries: 2` on the ECS steps would absorb one such duplicate inside the run (the steps are
  idempotent and `reattach` finds a running task). Not changed during the week (hands off); a
  candidate for after it.
- **Is it a known issue?** Not documented by AWS for MWAA Serverless (nothing in its docs or
  re:Post as of 2026-11-21). It matches a known class of Airflow 3.x race, and Serverless runs
  Airflow 3.0.6: with more than one scheduler, a running task instance's state can be
  overwritten (e.g. RUNNING back to SCHEDULED), so it is dispatched again and the second worker
  is refused with `invalid_state`. See apache/airflow
  [issue #59378](https://github.com/apache/airflow/issues/59378) (two such paths, said to exist
  in every 3.x release with two or more schedulers) and its fix,
  [PR #63266](https://github.com/apache/airflow/pull/63266); similar reports in
  [issue #65708](https://github.com/apache/airflow/issues/65708) (intermittent `invalid_state`
  409s, more frequent under concurrency) and the community discussions of a task run by two
  workers at once. How many schedulers Serverless runs isn't public, so the match is strong but
  unconfirmed; the fixed release wasn't checked. Nothing on Serverless is configurable for it;
  if it recurs, an AWS support case can cite the correlation id
  `01a1fc1e-2b06-7678-abac-bf0899a09dd8` from attempt 2's log.
- **The S3 requests don't scale with the day runs (revises the note above).** 11-21 had one
  and a half day runs (the failed 03:13 run did `sim`, `bronze` and part of `dbt_day` before the
  07:13 run redid it all), yet its gross cost was $0.504 against $0.489 on 11-20: Glue doubled
  ($0.017 to $0.033) and MWAA Serverless rose ($0.031 to $0.036), but S3 moved only from $0.403
  to $0.406. So the ~77,000 daily Tier-1 requests are not mostly the chain's own work, and the
  earlier "comes with each day's run" was wrong. The source is still unknown (something
  steady, perhaps service-side reads of the stack's buckets). Finding it needs S3 request
  metrics or CloudTrail data events, a Terraform change for after the week. Gross costs so far:
  11-18 $0.488, 11-19 $0.468, 11-20 $0.489, 11-21 $0.504, 11-22 $0.457 (estimated, partial).
- **The Sunday maintenance ran as designed (11-23).** The run that took 11-22 passed the
  `dbt_maintenance_due` gate and ran `dbt_maintain` after `mark_done`, so the marker kept its
  usual time (03:29:37) and the run ended at 03:36:39. `OPTIMIZE` compacted every silver
  `_versions` table (most from 6-8 data files to 1, delete files to 0) and every table's guard
  reported rows and checksum unchanged (D6). Bronze maintenance stayed skipped (monthly).
  Gross costs: 11-22 $0.476 (final), 11-23 $0.484 (estimated, partial); S3 still about $0.40
  a day, maintenance included, so it doesn't explain the requests either.
- **Found after the week: the S3 requests are `reconcile`'s (corrects the note above).** S3
  server access logs, turned on 2026-11-24 22:53 UTC (one apply, the owner's OK: 11 added),
  show 11-25's truth bucket with 82,915 LISTs, all by `lhs-reconcile` through Athena
  (`AWS_ATHENA` user agent) between 03:25 and 03:27, the `reconcile` step. The truth tables use
  partition projection on `dt` from 2020-01-01 to NOW, so every full-history query lists all
  2,521 projected days of a table, empty or not; 20,166 distinct prefixes, each listed 3-6
  times. The other buckets together had under 140 LISTs. The 11-21 reasoning was wrong: the
  failed run stopped at `dbt_day` and never reached `reconcile`, so that day had one
  reconcile like any other. Fix options are in the design doc's "As built: slice 5".
