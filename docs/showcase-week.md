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

## Hiccups

Retries, failures, alerts and dropped ticks, from the event log and the emails.

| Time (UTC) | What | Cause | Healed by itself? |
|---|---|---|---|

## Manual looks

| Time (UTC) | Who | What was looked at | Action taken |
|---|---|---|---|
| 2026-11-17 23:13 | Claude (read-only) | Launch check: both workflows' trigger modes, the alarm's state and actions, the `lhs_daily` schedule | None |
