# ADR 0054: Two alerts on the GCP path, a stall and a dead letter, and no Snowflake alert object

- Status: Accepted, 2026-12-16 (phase 5 D7, built in slice 3; 0053 is reserved for optional
  slice 5)
- Date: 2026-12-16

## Context

Phase 5's path (ADR 0050) has no code of its own to fail: Pub/Sub's export subscriptions write
BigQuery rows and Avro files, and Snowpipe auto-ingest loads the files. What can still go wrong,
and where it shows:

- **A message no warehouse can store** (a producer bug the schema can't see, such as nanoseconds
  in a `timestamp-micros` field): the subscription tries it five times and forwards it to
  `lhs-transactions-dead` (slice 2: 106 s from publish).
- **A subscription that can't deliver at all:** a lost grant, a deleted bucket or table, a table
  whose schema no longer matches. Pub/Sub puts the subscription into an error state ("Bucket
  permission denied", "Table not found"), keeps every message in its backlog for the retention
  period (7 days), and **dead-letters none of them** (Pub/Sub's Cloud Storage and BigQuery
  troubleshooting pages, read 2026-12-16). Nothing fails loudly; the backlog just ages.
- **Snowflake not pulling** Cloud Storage's file announcements: the pipe paused, its
  integration broken, or the trial over (about 2027-01-08). The announcements age on
  `lhs-gcs-notify-snowflake`.
- **Snowpipe refusing a file** (a row its table can't hold): Snowflake records it in
  `COPY_HISTORY` and moves on. Nothing reaches Pub/Sub (slice 2's `gcp pipe-refusal`). `gcp
  check` fails the file's days (ADR 0052), but only when someone runs it.

D7 asked for alerts on the first three by Cloud Monitoring, and left the Snowflake side to this
slice.

## Decision

1. **Two Cloud Monitoring alert policies, each emailing the owner** (one email channel; the
   address in `terraform.tfvars`, defaulting to `owner_member`'s, never in git). Both send an
   email when an incident opens and when it closes, and close themselves after 30 minutes
   without data. Terraform, `terraform/gcp/alerts.tf`.
2. **"Stalled": the oldest unacked message on `lhs-transactions-bq`, `lhs-transactions-gcs` or
   `lhs-gcs-notify-snowflake` older than 10 minutes** for a minute, per subscription
   (`oldest_unacked_message_age_by_region`, the regional metric Pub/Sub's monitoring page
   recommends). Why 10 minutes:
   - Normal is under two minutes. The BigQuery subscription acks within seconds; the Cloud
     Storage one when its one-minute file closes; Snowflake pulls an announcement within 20 s
     once warm (4.5 minutes for the very first pull).
   - A replay at `--speed 0` publishes a day in about 2 s: a burst, cleared in a minute. At
     `--speed 1` the backlog is steady at about a minute. An idle topic has no backlog at all.
     So neither a fast replay nor a quiet week opens an incident.
   - A poison message is dead-lettered in about 2 minutes, well inside 10, so it raises the
     dead-letter alert and not this one: **one event, one alert.**
   - 10 minutes is a thousandth of the 7-day retention, after which messages would be lost.
   Missing data closes an incident and never opens one (Pub/Sub's metrics have gaps, and a
   subscription with nothing to report isn't stalled).
3. **"Dead-lettered": any message forwarded by either delivery subscription**
   (`dead_letter_message_count`, which Pub/Sub's monitoring page names for this), summed over a
   rolling 5 minutes, above zero. One forwarded message keeps the condition true for 5 minutes,
   which outlasts the metric's gaps, and then the incident closes by itself: the message stays
   on `lhs-transactions-dead` for 7 days to be read. An alert on that subscription's backlog
   instead ("open until someone reads it") was considered; it is the better operations rule,
   but `gcp dead-letter` acknowledges its probe at once, so the drill would race the metric.
4. **The drill for the stall alert is a lost grant**, the likeliest real cause: `drill_stall_gcs
   = true` removes Pub/Sub's Object Creator on the bucket (an apply), one valid message on a
   probe day (`gcp stall-drill`, 2000-01-03) waits in the Cloud Storage subscription's backlog,
   the alert fires, and `drill_stall_gcs = false` (another apply) puts the grant back. BigQuery
   gets the message at once; Snowflake only after the grant returns, which shows the stall lost
   nothing. Each apply needs the owner's OK. A variable in code, not a `gcloud` edit, so the
   change goes through the plan like any other.
5. **No Snowflake alert object.** A Snowflake `ALERT` on `COPY_HISTORY` with an email
   integration would see refused files, which nothing on GCP sees. Not built, because:
   - It sits on the trial, which ends about 2027-01-08: the alert would die with it within
     three weeks, and its own failure mode (the trial ending) is exactly when it goes quiet.
   - It costs credits while idle: a scheduled alert runs a query on a schedule, a warehouse
     alert resumes a warehouse (one minute's minimum billing each time; amended 2026-12-16:
     `LHS_WH` is adaptive, billed per query, so the cost argument is weaker than written, but the
     trial-end argument stands: ADR 0055 and `docs/cost.md` 3c). Everything else in
     phase 5 bills nothing while idle, and that is the property worth keeping.
   - The commonest Snowflake-side failures are already seen from GCP: a paused or broken pipe,
     or an ended trial, stops the pulls, and the stall alert on `lhs-gcs-notify-snowflake` fires.
   - What is left, a refused file, is a producer or contract bug: the dead-letter alert sees
     BigQuery's side of such bugs at once, and `gcp check` fails the day.
   The gap is stated, not hidden: **a value BigQuery stores and Snowflake refuses (slice 2's
   10^17 in `decimal(18,2)`) raises no alert**; only `gcp check` finds it.

## Consequences

- An email within 5 to 10 minutes of the condition (60 s sampling, up to 4 minutes before data
  is visible, up to 5.5 minutes of alert evaluation), and another when it clears. Monitoring's
  alert policies and email channels cost nothing at this count.
- Snowflake stopping is visible from GCP, for free. When the trial ends, the stall alert opens
  on `lhs-gcs-notify-snowflake` and stays open while files are published: the cue to destroy
  `terraform/gcp` or rebuild Snowflake (ADR 0047).
- **In production:** Snowpipe can push its own error notifications to a Pub/Sub topic (a pipe's
  `ERROR_INTEGRATION`, an outbound `GCP_PUBSUB` notification integration), which the same
  Monitoring policy would alert on: refused files alerted with no warehouse and no schedule.
  Not verified for an AWS-hosted account, and a change to the pipe's definition (ADR 0050 says
  the pipe is never replaced), so it is the next step rather than this one. A team would also
  route alerts to an on-call tool rather than email, and add the freshness check of optional
  slice 4.
- The drill variable stays in the code, default false, documented as never left on.
