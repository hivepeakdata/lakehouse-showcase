# ADR 0050: Pub/Sub fans out to BigQuery, and to Snowflake through Cloud Storage and Snowpipe

- Status: Accepted, 2026-12-16 (phase 5 D3, recommendation C, accepted by the owner on
  2026-12-16; slice 1 built the BigQuery branch, slice 2 the Snowflake branch)
- Date: 2026-12-16

## Context

Phase 5 publishes the landing rows of `transactions` to the Pub/Sub topic `lhs-transactions`,
schema-checked against the generated Avro contract (ADR 0051). Two warehouses have to receive
them: BigQuery, GCP's own, and Snowflake, which runs on AWS us-east-2 in this showcase (ADR 0047)
and which the target employer runs. The volume is about 2,000-2,500 messages per landing day,
around 1.5 MB of Avro.

The ways from a Pub/Sub topic into a warehouse, by how much code they need:

- **Export subscriptions,** with no code: a BigQuery subscription writes each message as a row;
  a Cloud Storage subscription batches messages into files.
- **A function per message** (Cloud Run, push) writing to Snowflake with Snowpipe Streaming.
- **Dataflow,** from a Google template or a Beam pipeline, streaming into either warehouse.

Snowflake loads files from Cloud Storage with Snowpipe. Auto-ingest from GCS needs a
notification integration pulling Cloud Storage's `OBJECT_FINALIZE` events from a Pub/Sub
subscription. No Snowflake page said whether that works for an account hosted on AWS (phase 5
design, "As built: slice 1"), so slice 2 tried it before building anything else.

## Decision

1. **One topic, two subscriptions, each delivering on its own** (fan-out):
   - `lhs-transactions-bq`, a BigQuery subscription into `lhs_gcp.transactions_raw` (slice 1);
   - `lhs-transactions-gcs`, a Cloud Storage subscription writing Avro files with the topic's
     schema and Pub/Sub's metadata (`message_id`, `publish_time`, `attributes`,
     `subscription_name`) into `gs://<project>-lhs-landing/transactions/`.
   Each has its own retries and dead-letter policy (5 attempts, then `lhs-transactions-dead`). A
   failure on one branch doesn't hold the other back.
2. **Snowpipe auto-ingest loads each file once** into `LHS_GCP.RAW.TRANSACTIONS`, a native
   Snowflake table. Cloud Storage announces each finalized file on `lhs-gcs-notify`, and
   Snowflake's notification integration pulls them from `lhs-gcs-notify-snowflake`. No function.
   **Auto-ingest works for an AWS-hosted account:** the trial in AWS us-east-2 created a
   `GCP_PUBSUB` notification integration with a Google service account of its own, and the
   first replayed day loaded through it (phase 5 design, "As built: slice 2"). So the fallback, a
   Cloud Run function calling Snowpipe's REST API, has no job, and isn't built.
3. **A one-minute batch window** (`max_duration = 60s`, the minimum; `max_bytes` 100 MiB).
   Snowpipe has had no per-file charge since 2025-12-08 (0.0037 credits per GB), and Cloud
   Storage's writes cost $0.005 per 1,000, so the window costs nothing worth weighing either way:
   it is a latency choice, and shorter is better. Files are written only while messages arrive.
   Pub/Sub writes several files in parallel per window (seven for one day's 2,438 messages).
4. **Raw, with duplicates kept,** like bronze and `transactions_raw` (D5): the contract's
   columns, the Pub/Sub metadata the files carry, and Snowpipe's `_file`, `_file_row` and
   `_loaded_at`. Columns and the pipe's `SELECT` are generated from the `.avsc` by `sf setup`,
   as BigQuery's columns are derived from it in HCL, so the three schemas can't drift.
5. **`ON_ERROR = SKIP_FILE`** (Snowpipe's default, stated): a file with a row the table can't
   take loads nothing, and `COPY_HISTORY` records it, which `gcp check` reads (ADR 0052).
6. **The pipe is never replaced.** `CREATE OR REPLACE PIPE` drops its load history, and Snowpipe
   would load every file still in the bucket a second time. `30_gcp.sql` is `IF NOT EXISTS`
   throughout, and a contract change is a deliberate migration.
7. **No keys, and named exceptions only** (ADR 0049). Snowflake reaches GCP as two Google
   service accounts that it holds: one reads the bucket (a custom role with exactly
   `storage.buckets.get`, `storage.objects.get` and `storage.objects.list`), the other pulls
   the notification subscription (Subscriber there, and Monitoring Viewer on the project, which
   Snowpipe asks for). The organization's domain-restricted sharing refused both grants, so this
   project replaces it with the managed constraint `iam.managed.allowedPolicyMembers`: our
   organization plus exactly those two accounts.

## Why both a loaded table here and catalog-linked gold in phase 4

Phase 4 has Snowflake read gold where it lives, as Iceberg through the Glue catalog (ADR 0047):
gold is already modelled and governed on AWS, and a copy would be one more thing to keep in step.
This path is ingestion: raw events arriving in Snowflake's own storage, ready for Snowflake-side
modelling. Loading into a native table is how most Snowflake teams ingest, and it shows the
file-based Snowpipe they run. The two answer different questions, and the showcase has both.

## Alternatives considered

- **BigQuery subscription only:** the simplest, with no Snowflake. It drops the half of the
  phase the target stack runs.
- **A Cloud Run function per message, Snowpipe Streaming:** push delivery hands a function one
  message per request in no fixed order, but Snowpipe Streaming's exactly-once rests on an
  offset token per channel, which needs ordered, resumable input. At 2,500 rows a day,
  opening channels from short-lived instances costs more than it saves.
- **Dataflow:** streaming workers bill by the hour while the job runs, for no transformation
  the subscriptions don't already do. It would need windows like MSK (ADR 0029). Optional slice
  5 shows Beam once, on a real aggregate.
- **A function calling Snowpipe's REST API** on each finalized file: needed only if auto-ingest
  had failed cross-cloud. It didn't, and a function repeating what auto-ingest does would be
  code with no job.
- **Switching domain-restricted sharing off on the project,** or lifting it around each apply:
  simpler, but the first lets the project grant anything to anyone, and the second makes every
  later change to those grants a three-step manual job.

## Production answer

At this volume, the same. The lines where it changes:

- **Sub-second latency at volume:** Snowpipe Streaming from a long-running consumer (a GKE or
  Cloud Run service on a pull subscription, or the Kafka connector), with an offset token per
  channel. Files can't get below about two minutes here: a minute to close the file, then
  Snowpipe's notification and load.
- **Transformation in flight, or high volume:** Dataflow (Beam), reading the topic and writing
  to BigQuery, or files for Snowpipe. Its workers cost money every hour they run (one small
  streaming worker is of the order of $0.10 an hour, so tens of dollars a month always-on: an
  estimate, not read from the price list; slice 5 measures one window), which pays off when there
  is real work per event or real volume to autoscale over.
- **More data per file:** `max_bytes` would close files before the window, and the window could
  grow toward its 10-minute maximum if latency allowed. Snowflake's 100-250 MB advice is about
  per-file overhead that no longer bills.
- **Error notifications from the pipe** (Snowpipe's `ERROR_INTEGRATION` to a Pub/Sub topic),
  alerting on a refused file the moment it happens rather than at the next check (slice 3).

## Consequences

- A message reaches Snowflake about two to five minutes after publish (the first load took four
  and a half minutes from the file closing; later notifications took seconds), and BigQuery in
  seconds. `gcp check` runs after both have settled.
- The bucket keeps files 30 days, longer than Snowpipe's 14 days of load history and
  `ALTER PIPE ... REFRESH`'s 7, so a file is never gone while Snowflake could still be asked to
  load it, and a refused file stays readable for the check.
- Rebuilding Snowflake's side is two `sf setup` steps around one apply: the integrations first
  (their service accounts go in `terraform.tfvars` as `snowflake_gcs`), then the pipe, because
  `CREATE PIPE` fails until the grants exist. A new Snowflake account has new service accounts,
  so a new trial means one more apply.
- The two branches refuse different things. A timestamp past year 9999 is dead-lettered by the
  BigQuery subscription but stored by Snowflake; a decimal past `NUMBER(18,2)` is stored by
  BigQuery's NUMERIC but refused by Snowpipe (phase 5 design, "As built: slice 2"). Raw keeps
  what each can hold; `gcp check` and the dead-letter topic show the difference.
- Egress from GCS to Snowflake on AWS is internet egress, $0.12 per GiB after the free 100 GB a
  month: nothing at this volume, and the line that grows first at scale.
