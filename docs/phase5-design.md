# Phase 5 design (GCP ingestion: Pub/Sub into BigQuery and Snowflake)

Status: **decided (2026-12-16):** the owner accepted every recommendation in D1-D8 the same
day, and added slice 5 (optional: a Beam pipeline, tested locally and run once on Dataflow).
To be recorded in ADRs 0048 onwards as the slices land. Items marked "verify" are checked
against the vendor's current docs in the slice named, before anything rests on them; where a
check changes a decision, the decision is taken again with the owner. **No price in this
document has been read from a price list yet:** every cost is an order of magnitude to be
replaced in slice 1 (D8).

Depends on: [streaming design](streaming-design.md) (`sim stream`, the `Sink` protocol, the
stream-vs-batch check, ADRs 0030 and 0033), [phase 3 design](phase3-design.md) (the Avro contract
generated from `platforms.yml`, ADR 0041; CI without cloud credentials, ADR 0035),
[phase 4 design](phase4-design.md) (the Snowflake trial and `snowflake/`, ADR 0047), ADR 0009
(no long-lived keys), ADR 0012 (disposable infrastructure).

## Purpose

Phases 1-4 run on AWS, with Snowflake and MotherDuck reading from it. Phase 5 adds a second
cloud's ingestion path, fed by the same events, and proves it lands the same data. What it has
to show, in an interview or a post:

- **event-driven ingestion on GCP:** Pub/Sub, subscriptions that deliver without code where
  that's enough, and a serverless function where code is needed;
- **one contract, two clouds:** the Pub/Sub topic's schema is the Avro contract already generated
  from `platforms.yml` for Kafka (ADR 0041), not a copy;
- **Snowpipe and BigQuery:** the same events land in Snowflake's own storage through Snowpipe
  and in BigQuery through a subscription, and both are proven equal to landing, row for row,
  the way `stream check` proves Kafka equal to bronze (ADR 0033);
- **no keys across clouds:** people sign in to Google, workloads run as service accounts with
  no keys, and Snowflake reaches GCS through its own integration;
- **alerts:** freshness and failure alerts on the GCP path;
- **the cost:** a GCP section in `docs/cost.md`, measured.

It doesn't move the lakehouse to GCP, add BigLake or Iceberg on GCS, run Datastream or Composer,
run Dataflow beyond optional slice 5's one window, or change anything in phases 1-4 beyond `sim stream` gaining a second sink (see "Out
of scope").

## What exists today

- **`sim stream` replays landing days of `transactions`** as messages keyed by transaction id,
  paced by `--speed` (`simulator/src/expense_sim/stream.py`). The Kafka client sits behind a
  `Sink` protocol, and tests use a fake sink with no broker.
- **The message contract is generated:** `contracts/kafka/*.avsc` comes from `platforms.yml`
  (`sim avro-schema`), and CI checks it (ADR 0041). On Kafka, values are framed for the Glue
  Schema Registry; plain Avro binary is the same record without the framing.
- **The volume is small:** about 2,000-2,300 transactions a landing day (2,232 on 2026-12-03,
  14,152 over 2026-11-26 to 12-02; streaming design, slices 2-4). Kilobytes to low megabytes a
  day.
- **`stream check` proves the stream equal to bronze row for row** for every replayed day
  (ADR 0033). That is the model for this phase's check.
- **Snowflake is a trial account** on AWS US East (Ohio), set up from `snowflake/sql/` by
  `sf setup`, with key-pair connections in `~/.snowflake/` (ADR 0047). **It ends 30 days after
  sign-up (about 2027-01-08) or at $400 of credit**, whichever comes first.
- **There is no GCP project, Google identity set-up, or GCP code in the repo.**

## Proposed shape

```
platforms.yml ──► contracts/kafka/*.avsc ──► Pub/Sub schema (the same file, Terraform)

sim stream --sink pubsub ──► topic lhs-transactions (schema-checked, Avro binary)
                                │
              ┌─────────────────┼──────────────────────────────┐
              ▼                                                ▼
   BigQuery subscription                          Cloud Storage subscription
   (no code; table lhs_gcp.transactions_raw)      (Avro files, gs://<project>-lhs-landing/)
                                                               │
                                                     Snowpipe (auto-ingest if verified,
                                                     else a Cloud Run function on object
                                                     finalize calls Snowpipe's REST API)
                                                               ▼
                                                  Snowflake LHS_GCP.RAW.TRANSACTIONS

   dead-letter topic ◄── undeliverable messages        Cloud Monitoring alerts ──► owner's email

gcp check --day D:  landing (S3) == BigQuery == Snowflake, row for row; duplicates reported
```

## Decisions

### D1. Where it lives

Options:

- **A. A separate repository.**
- **B. This repository, in its own folders.**

**Recommendation: B.** The events and their contract come from `platforms.yml`, and the repo's
first rule is that the spec is the one source. A separate repository would copy the spec or the
schema, and lose the point of the phase: one contract feeding two clouds.

Layout:

- `gcp/`: a uv project (`lhs_gcp`), the only code that imports Google client libraries, as
  `spark/glue/` is the only Glue-aware code. It holds the check (`gcp check`), the function's
  source if D3 needs one, and the GCP side of the producer's sink if it doesn't fit in the
  simulator (D4).
- `terraform/gcp/`: a new root, disposable like `lakehouse` (ADR 0012). Its state lives in the
  existing state bucket under its own key: Terraform's S3 backend works whatever the provider,
  so there is one state store and one way to lock it. It uses the `google` provider pinned to a
  minor version, the same Terraform `>= 1.17`, and `default_labels` in place of `default_tags`
  (`project = lakehouse-showcase`, `managed_by = terraform`, `root = gcp`; GCP labels allow
  lowercase, digits, `-` and `_` only).
- `docs/runbooks/gcp.md`: the owner's manual steps (D2).

**One GCP project**, `us-west1` (Oregon, nearest `us-west-2`) unless slice 1 finds a reason
otherwise. **The project itself is the owner's** (created in the console with the owner's Google
account and billing account, a runbook step), and Terraform manages everything inside it. A
budget with an email alert at a low amount (D8) goes on the billing account; whether Terraform or
the owner creates it depends on the billing permissions the owner's account has (verify).

### D2. Identity: no keys anywhere

The GCP mirror of ADR 0009:

- **People:** the owner signs in with `gcloud auth login` and `gcloud auth application-default
  login` (Google's own sign-in and MFA). Terraform and the scripts use those application-default
  credentials. No service account key is ever created or downloaded.
- **Workloads:** each runs as its own service account with no keys: the function (if any), the
  BigQuery and Cloud Storage subscriptions (Pub/Sub's own service agent, granted write on exactly
  one table or bucket), and a read-only identity for `gcp check` (or the owner, read-only roles).
- **A guard:** the org policy constraint `iam.disableServiceAccountKeyCreation` set on the
  project, so a key can't be made by mistake. Verify in slice 1 that the constraint can be set at
  project level on a project with no organization (a personal Google account has none).
- **Snowflake reading GCS:** a Snowflake storage integration for GCS creates a Google service
  account on Snowflake's side; we grant it read on one bucket (and, for auto-ingest, subscribe
  on one notification subscription). The same pattern as `lhs-snowflake` on AWS: Snowflake's
  principal, our grant, no key on our side. Objects are created from `snowflake/sql/30_gcp.sql`
  by `sf setup`, never by hand (ADR 0047's rule).
- **A function calling Snowflake** (only if D3 needs one): Snowflake's workload identity
  federation for Google service accounts, if it is available to the trial account (verify), so
  the function holds no secret. The fallback is a key pair in Secret Manager, readable only by the
  function's service account. That is a key, so it needs its own ADR saying why.

### D3. The path from Pub/Sub to the warehouses

Options:

- **A. BigQuery subscription only.** Pub/Sub writes each message into a BigQuery table, with no
  code. Cheapest and simplest, but no Snowflake and no Snowpipe.
- **B. A Cloud Run function per message, writing to Snowflake with Snowpipe Streaming.** Lowest
  latency, row-level. But push delivery gives one message per request. Exactly-once in Snowpipe
  Streaming relies on offset tokens per channel, which a push function handed messages in no
  fixed order can't keep. And at about 2,000 rows a day, opening channels from short-lived
  instances costs more than it saves.
- **C. Fan-out: a BigQuery subscription and a Cloud Storage subscription on the same topic.**
  The Cloud Storage subscription batches messages into Avro files on GCS. Snowpipe loads each
  file once, and its load history skips a file it has already loaded. If auto-ingest from GCS
  works for an AWS-hosted Snowflake account (verify), no code is needed. If not, a Cloud Run
  function triggered on object finalize calls Snowpipe's REST API with the file's name.
- **D. Dataflow,** from a Google-provided template or a Beam job, into BigQuery or Snowflake.
  The closest match to what larger GCP shops run, but streaming workers bill by the hour while
  the job runs. It would need demo windows like MSK (ADR 0029), for very little data.

**Recommendation: C.**

- It shows Pub/Sub's fan-out: one topic, two subscriptions, each delivering independently, each
  with its own retry and dead-letter settings.
- Files are the right unit at this volume. The batch size and file format (Avro, with the topic's
  schema) are a cost choice, not just a default, which is worth writing up.
- It uses Snowpipe, file-based, which is the Snowflake ingestion most teams run.
- **The function has a real job or no place.** If auto-ingest works cross-cloud, the Snowflake
  path needs no function, and the function's job moves to D7's freshness checker (slice 4). A
  function that duplicates what auto-ingest does would be a design smell an interviewer would
  rightly ask about.
- B is recorded as the answer for sub-second latency at volume (a long-running consumer, not a
  push function); D as the answer when transformations run in flight at volume. Both go in the
  ADR with their costs.

**Why not D, even though Dataflow is common in GCP shops.** The owner asked whether Dataflow in
demo windows would be worth it to match a GCP-based stack more closely. Not in the main path:

- A Google-provided template (Pub/Sub to BigQuery) is mostly configuration: it would show that
  Dataflow can be deployed, not that the owner can build on it. The skill worth showing is a
  Beam pipeline written here, which is new SDK and packaging (Flex Templates, containers) to
  learn.
- At this volume Dataflow would have no job the subscriptions don't already do. A stage with
  nothing to do is the weak answer to "why is this here?".
- Streaming workers bill by the hour while they run, so it would need windows like MSK
  (ADR 0029), plus their open and close steps and runbook.

What the phase shows instead is the call itself: subscriptions with no code at this volume,
and Dataflow where there is real transformation in flight or real volume, with the line written
down in ADR 0050. Phase 2's Spark job already shows the streaming concepts Beam shares (event
time, windows, watermarks, late data, exactly-once through checkpoints), with `stream check`
proving it row for row (ADR 0033). Slice 5 is the optional, cheap way to show Beam itself:
the same per-minute aggregate as `lhs_stream`'s `spend_by_minute`, written in Beam, tested free
with the DirectRunner, and run once on Dataflow.

Verify in slice 1:

- that Cloud Storage subscriptions can write Avro with the topic's schema, and which Pub/Sub
  metadata (message id, publish time, attributes) each subscription type can write alongside the
  data;
- that BigQuery subscriptions can use the topic schema (`use_topic_schema`) with our Avro types:
  `decimal(18,2)` as a logical type, timestamps in microseconds;
- whether Snowpipe auto-ingest from GCS is supported for a Snowflake account hosted on AWS, and
  if not, what the REST API's authentication accepts (key pair, workload identity federation);
- what Snowflake bills for file-based Snowpipe (per GB or per file) and what Google bills for
  egress from GCS to Snowflake on AWS.

### D4. The message and the producer

- **The topic's schema is `contracts/kafka/lhs.transactions.v2.avsc` itself,** passed to Terraform's
  `google_pubsub_schema` with `file()`, encoding `BINARY`. No second copy: a CI test fails if the
  Pub/Sub schema's definition differs from the generated file. Verify in slice 1 that Pub/Sub
  accepts the file as is (logical types, defaults, namespaces), and how Pub/Sub schema revisions
  compare with the Glue registry's BACKWARD check. If Pub/Sub doesn't check compatibility,
  ADR 0036's major-version rule is what guards it, and the ADR says so.
- **The producer is `sim stream --sink pubsub`**: a `PubSubSink` behind the existing `Sink`
  protocol, sending plain Avro binary (the Kafka path's encoder without the registry framing).
  The message carries the transaction id as an attribute. Pacing, shuffling and day selection
  stay exactly as they are. `--sink kafka` stays the default, so phase 2's commands don't change.
  Verify whether the Google client can live in the simulator as an optional extra (`uv sync
  --extra gcp`) without touching its tests. If not, the sink lives in `gcp/` and the CLI loads it
  only when asked.
- **Ordering:** not used. Landing in both warehouses is raw, so order doesn't matter there, and
  ordering keys would cost throughput for nothing. The ADR records that a consumer that needed
  per-transaction order would set ordering keys on the transaction id, as Kafka does with keys.
- **Who runs it:** the owner, locally, with application-default credentials, as the first
  streaming slices did. A Cloud Run job for the producer is out of scope.

### D5. What lands, and where

Raw, like bronze and `transaction_events` (ADRs 0014, 0031): no cleaning, no dedup, no renames.

- **BigQuery:** dataset `lhs_gcp`, table `transactions_raw`, created by Terraform (unlike
  Athena's tables, which dbt creates: here the table is the subscription's target, so its schema
  is part of the infrastructure). Columns: the contract's, plus the Pub/Sub metadata the
  subscription writes (message id, publish time). Partitioned by publish date.
- **Snowflake:** database `LHS_GCP`, table `RAW.TRANSACTIONS`, a native Snowflake table, not
  Iceberg. This is the "load into the warehouse" pattern, deliberately different from phase 4's
  catalog-linked reads of gold, and the ADR says why both exist. Columns: the contract's, plus
  `_file` and `_loaded_at` from Snowpipe's metadata, plus the Pub/Sub metadata if the files carry
  it.
- **Duplicates:** Pub/Sub delivers at least once, so either table may hold a message twice. The
  tables keep duplicates, as bronze keeps landing's. Dedup is a query on the message id, not a
  change to raw.

### D6. The check: landing equals BigQuery equals Snowflake

`gcp check --from D1 --to D2`, the same idea as `stream check` (ADR 0033):

- reads each day's `transactions` landing rows (S3, `lhs-showcase-readonly`), BigQuery's rows
  for the day (read-only), and Snowflake's (connection `lhs`, a read-only role);
- compares the data columns row for row after removing duplicate message ids, and fails on any
  missing or extra row;
- reports the duplicates it removed (count and ids) without failing, so at-least-once delivery
  shows up as a number rather than an error.

Done for a day only when it passes for both warehouses. The day comes from what was replayed,
not from the clock.

### D7. Alerts

- **Dead-letter topic:** each subscription sends undeliverable messages, after a set number of
  tries, to `lhs-transactions-dead`. A slice-2 test sends a message that breaks the table schema
  and finds it there.
- **Cloud Monitoring alert policies**, to an email channel (the owner's address, in
  `terraform.tfvars`, never in git):
  - the oldest unacknowledged message on either subscription older than a threshold (the path
    stalled);
  - any message on the dead-letter topic (something failed);
  - if a function exists, its error count above zero.
- **Snowflake's side:** `COPY_HISTORY` for the pipe is read by `gcp check`, and a pipe in error
  fails the check. A Snowflake alert object, with its email integration, is possible but sits on
  the trial; slice 3 decides whether it is worth it.
- **Optional (slice 4): a cross-cloud freshness function.** A Cloud Run function on a Cloud
  Scheduler cron that reads the newest day in AWS (`done/` markers), in BigQuery and in Snowflake
  and alerts when they disagree. It is the one function with a job no managed service does here,
  and it needs no keys if both hold: AWS trusts Google's identity token through
  `AssumeRoleWithWebIdentity` (a role in `terraform/lakehouse` trusting one service account's
  unique id), and Snowflake's workload identity federation works (D2). Verify both before
  building it.

### D8. Cost

Estimates to be replaced by measurements, from Google's Cloud Billing reports and Snowflake's
`account_usage`, in `docs/cost.md`. Each price below is to be read in slice 1 from the Cloud
Billing Catalog API or Google's pricing pages, and from Snowflake's Service Consumption Table.

- **Pub/Sub, GCS, BigQuery storage and the subscriptions:** at a few MB a day, expected to fall
  inside Google's free tiers or come to cents a month. Verify each service's free tier and
  minimums, including the BigQuery subscription's write charge.
- **Egress, GCS to Snowflake on AWS:** internet egress per GB, on a few MB a day: cents.
- **Snowpipe:** per GB loaded or per file, on trial credits. With a file every few minutes during
  a replay, the per-file part, if there is one, is what matters, and it sets the subscription's
  batch window.
- **A function, if any:** expected inside the free tier at this many calls.
- **Nothing bills by the hour** in recommendation C, so unlike MSK there are no windows. The
  stack can stay up between demos, costing storage only. Option D would change that.
- **A budget alert on the billing account** at a small amount, say $10 a month, so a mistake is
  found within a day, not at the end of the month.

### D9. Tests and CI

- pytest, no network, no Google credentials (ADR 0035): the `PubSubSink` against a fake
  publisher; the check's comparison logic on local frames, duplicates included; the function's
  handler, if any, against a fake Snowflake client.
- A test that the Pub/Sub schema Terraform reads is the generated `.avsc` (a path check, since
  Terraform reads the file itself).
- CI adds `terraform fmt -check` and `validate` for `terraform/gcp`, and the `gcp/` project's
  ruff and pytest. Still no cloud credentials in CI.

## Terraform

All in `terraform/gcp` (disposable), applied with the owner's OK each time:

- the APIs the phase uses (`google_project_service`), the org policy against service account
  keys (D2), the bucket for Avro files (uniform access, versioning off, a lifecycle rule deleting
  files after 30 days, since Snowflake and landing keep the data);
- the schema, the topic, the dead-letter topic, the two subscriptions, and the IAM bindings
  letting Pub/Sub's service agent write to exactly one table and one bucket;
- the BigQuery dataset and table (D5);
- the grant to Snowflake's GCS service account (its email from `sf setup gcp-trust`, in
  `terraform.tfvars`, as `snowflake_trust` is for AWS), and for auto-ingest the notification
  topic and subscription;
- the alert policies and email channel (D7);
- if needed: the function, its service account, and its Eventarc trigger;
- slice 4 only: the AWS role trusted by the function's service account, which goes in
  `terraform/lakehouse` (it is an AWS role).

Not Terraform: the GCP project and its billing link (the owner, runbook), and Snowflake's
objects (`snowflake/sql/30_gcp.sql`, `sf setup`).

## Build slices

1. **Verify, the project, the topic and BigQuery.** D3, D4 and D8's verify items first, answered
   with sources in an "As built" section. Then the runbook (the owner creates the project and
   links billing), `terraform/gcp` with the schema, topic, BigQuery subscription, dataset and
   dead-letter topic (an apply, with the owner's OK), and `sim stream --sink pubsub`. Done when:
   one replayed day is in BigQuery, `gcp check` passes for it on the BigQuery side, and a
   message that breaks the schema is refused at publish.
2. **Cloud Storage and Snowflake.** The bucket and Cloud Storage subscription, `30_gcp.sql`
   (storage integration, stage, file format, table, pipe), and the function if D3's verify found
   one needed. Done when: the same day passes `gcp check` on both sides, a bad message reaches the
   dead-letter topic and is recorded, and a second load of the same file loads nothing.
3. **Alerts, cost and the write-up.** D7's alert policies, tested by stopping a subscription and
   by a dead-lettered message, with the alert emails recorded. A GCP section in `docs/cost.md`,
   measured. The phase's ADRs, and the CLAUDE.md "Working on phase 5" section. Done when: both
   alerts have fired and cleared on record, and every cost on the page has a source and a date.
4. **Optional: the cross-cloud freshness function** (D7), only if both its verify items pass.
   Done when: it runs on its schedule with no key anywhere, and alerts when one cloud's newest
   day is held back on purpose.

5. **Optional: the same aggregate in Beam.** A Beam pipeline in Python (in `gcp/`) reading
   the topic through its own pull subscription and computing per-minute spend in event-time
   windows, with the same watermark and late-data rules as `lhs_stream`'s `spend_by_minute`
   (ADRs 0031, 0034), written to a BigQuery table. Tests run it on the DirectRunner over a fixed
   set of messages, with no network (D9). Then one run on Dataflow in a short window: started
   and drained by a script with the owner's OK, its subscription and table in Terraform, the
   job itself not (a running job is not infrastructure to keep). Done when: the DirectRunner
   tests pass in CI; one replayed day's Dataflow output equals `spend_by_minute` for the same
   day, minute for minute; the job is drained with nothing left running; and its cost is
   measured in `docs/cost.md`. Starts only after slice 3, and only if time allows: it is the
   least necessary slice in the phase.

**Timing:** slice 2 needs the Snowflake trial, which ends about 2027-01-08 or at $400. If slice 2
can't finish before then, the choice is the owner's: a new trial, rebuilt from `snowflake/` with
one apply, as ADR 0047 planned; or a paid account. Slice 1 has no Snowflake dependency and can
start any time.

## ADRs (to write as the slices land)

- 0048: GCP ingestion lives in this repo, in `gcp/` and `terraform/gcp`, with its state in the
  existing state bucket (D1).
- 0049: no service account keys; people use Google sign-in, workloads use keyless service
  accounts, Snowflake reaches GCS through its own integration (D2).
- 0050: Pub/Sub fans out to a BigQuery subscription and a Cloud Storage subscription loaded by
  Snowpipe; Snowpipe Streaming and Dataflow recorded as the answers at other latencies and
  volumes (D3).
- 0051: the Pub/Sub schema is the generated Avro contract, unchanged (D4).
- 0052: landing equals BigQuery equals Snowflake, row for row, with duplicates reported, not
  failed (D6).
- 0053, if slice 5 is built: the Beam pipeline runs on Dataflow only in a window, and its
  output is proven equal to `spend_by_minute` (D3, slice 5).

## Out of scope for this phase

- **Dataflow in the main path, or kept running** (D3 D): the production answer at volume, with
  its cost estimated in the ADR. Slice 5's one window is the exception.
- **Datastream:** it replicates databases (change data capture), and the simulator has no source
  database. Showing it means running Cloud SQL by the hour for no new insight.
- Moving or copying the lakehouse to GCP: BigLake, Iceberg on GCS, dbt on BigQuery.
- Cloud Composer, or orchestrating this path from Airflow: the path is event-driven and needs no
  scheduler, apart from slice 4's cron.
- A producer running in the cloud (a Cloud Run job): the owner's machine is enough at this size.

## Decisions for the owner

All accepted by the owner on 2026-12-16.

1. D1: this repo, `gcp/` and `terraform/gcp`, state in the existing bucket, one project in
   `us-west1`.
2. D2: no service account keys, guarded by the org policy; Snowflake through its storage
   integration; a key in Secret Manager only with its own ADR.
3. D3: fan-out to a BigQuery subscription and a Cloud Storage subscription loaded by Snowpipe; a
   function only where it has a job.
4. D4: the generated `.avsc` as the Pub/Sub schema; `sim stream --sink pubsub`; no ordering keys.
5. D5-D6: raw tables keeping duplicates; `gcp check` row for row against landing.
6. D7: dead-letter topic and Cloud Monitoring alerts in slice 3; the freshness function as an
   optional slice 4.
7. D8: a budget alert at $10 a month; slice 1 starts now, and slice 2 runs before the
   Snowflake trial ends if it can, otherwise on a new trial rebuilt from `snowflake/`.
8. Slice 5: a Beam pipeline tested locally and run once on Dataflow, optional, after slice 3;
   not Dataflow in the main path (D3).

## Sources

None read yet for this draft. Slice 1 reads, and records here with dates: Google Cloud's docs for
Pub/Sub schemas, BigQuery subscriptions, Cloud Storage subscriptions, dead-letter topics and
Eventarc triggers, and for org policy constraints on projects without an organization; Google's
pricing pages or the Cloud Billing Catalog API for Pub/Sub, Cloud Storage, BigQuery and Cloud Run
functions; Snowflake's docs for GCS storage integrations, Snowpipe auto-ingest on GCS
(cross-cloud), the Snowpipe REST API's authentication, and workload identity federation; and
Snowflake's Service Consumption Table for Snowpipe. In this repo: `stream.py` (`Sink`),
`contracts/kafka/`, ADRs 0009, 0012, 0014, 0029-0036, 0041, 0047, and the streaming design's
volumes.
