# Phase 5 design (GCP ingestion: Pub/Sub into BigQuery and Snowflake)

Status: **slices 1-3 built and done (2026-12-16); slice 4 (optional) built and done (2026-12-17);** **slice 5 (optional) built 2026-12-17 and run on Dataflow 2026-12-18: done.**
**Decided (2026-12-16):** the owner accepted every recommendation in D1-D8 the same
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

1. **Done 2026-12-16.** **Verify, the project, the topic and BigQuery.** D3, D4 and D8's verify items first, answered
   with sources in an "As built" section. Then the runbook (the owner creates the project and
   links billing), `terraform/gcp` with the schema, topic, BigQuery subscription, dataset and
   dead-letter topic (an apply, with the owner's OK), and `sim stream --sink pubsub`. Done when:
   one replayed day is in BigQuery, `gcp check` passes for it on the BigQuery side, and a
   message that breaks the schema is refused at publish.
2. **Done 2026-12-16.** **Cloud Storage and Snowflake.** The bucket and Cloud Storage subscription, `30_gcp.sql`
   (storage integration, stage, file format, table, pipe), and the function if D3's verify found
   one needed. Done when: the same day passes `gcp check` on both sides, a bad message reaches the
   dead-letter topic and is recorded, and a second load of the same file loads nothing.
3. **Done 2026-12-16.** **Alerts, cost and the write-up.** D7's alert policies, tested by stopping a subscription and
   by a dead-lettered message, with the alert emails recorded. A GCP section in `docs/cost.md`,
   measured. The phase's ADRs, and the CLAUDE.md "Working on phase 5" section. Done when: both
   alerts have fired and cleared on record, and every cost on the page has a source and a date.
4. **Done 2026-12-17. Optional: the cross-cloud freshness function** (D7), only if both its verify items pass.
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
- 0054: two alerts on the path, a stall and a dead letter, one event raising one of them; no
  Snowflake alert object (D7, slice 3).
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

## As built: slice 1

### The verify items (read 2026-12-16)

Every answer below was read on 2026-12-16 from the page named (numbers refer to "Sources"). None
of Google's or Snowflake's pages showed a "last updated" date, so the read date is the date.
Google's `cloud.google.com/.../docs` pages now redirect to `docs.cloud.google.com`.

**D2, the org policy against service account keys. Changes a decision (put to the owner).**

- Setting any organization policy needs the Organization Policy Administrator role
  (`roles/orgpolicy.policyAdmin`), and its lowest grantable level is the organization [G10, G11].
  A project Owner can read policies but not set them: `roles/owner` holds `orgpolicy.policy.get`
  and not `orgpolicy.policy.set` [G11].
- So **on a project with no organization, nobody can set `iam.disableServiceAccountKeyCreation`**:
  there is no node to grant the admin role on. No page says so in one sentence; it follows from
  the two facts above. Google creates an organization automatically for a Google Workspace or
  Cloud Identity domain when its first project or billing account is created [G12], and
  organizations created on or after 2024-05-03 enforce this constraint by default [G9].
- What follows: the guard holds only if the owner's Google identity belongs to an organization
  (a Workspace or Cloud Identity domain), with the project created under it. In that case
  `terraform/gcp` sets the policy on the project explicitly (`enforce_key_policy = true`), even
  though such a new organization already enforces it, so the guard is in the code and not only a
  default. Without an organization, the guard is off (`enforce_key_policy = false`), and what's
  left is that no identity but the owner exists and nothing creates keys. That is a weaker claim,
  and ADR 0049 has to say so. The owner decides which (runbook step 1).
- **Decided 2026-12-16: an organization.** The owner set up Cloud Identity Free on the business
  domain (domain verified by TXT record), so the project is created under it and
  `enforce_key_policy = true` stays. No decision changes: D2's guard holds as designed. ADR 0049
  records this when slice 1 lands.

**D3, the subscriptions.**

- **BigQuery subscriptions can use the topic schema** (`use_topic_schema`) with our Avro types
  [G4]: decimal goes to `NUMERIC` or `BIGNUMERIC`, `timestamp-micros` to `TIMESTAMP`, `date` to
  `DATE`, and a union of null and one type to a `NULLABLE` column. Any other union is
  unmappable, and the contract has none. Every optional field in the topic schema must be
  optional in the table. The table must exist (Terraform creates it, D5).
- **Metadata a BigQuery subscription writes** (`write_metadata`) [G4]: `subscription_name`
  STRING, `message_id` STRING, `publish_time` TIMESTAMP, `attributes` STRING or JSON (all
  attributes as one JSON object), and `data` (only without a schema option). The names must not
  clash with the topic schema's, and ours don't.
- **A message the table can't take** is not acked, and goes to the dead-letter topic after the
  set number of tries. With a dead-letter topic set, Pub/Sub doesn't back off on
  schema-compatibility errors [G4].
- **Cloud Storage subscriptions write Avro** (or text), with the topic schema
  (`use_topic_schema`, Avro output only). With `write_metadata` the file's records carry
  `subscription_name`, `message_id`, `publish_time` (long, `timestamp-micros`) and `attributes`
  (a map), and no data field may use those names [G5]. Files close after `max_duration` (1 to 10
  minutes, default 5), `max_bytes` (from 1 KB) or `max_messages` (from 1,000), whichever comes
  first. Names are `<prefix><UTC datetime>_<uuid><suffix>` [G5]. Slice 2 builds on this.
- **Snowpipe auto-ingest from GCS on an AWS-hosted account:** no page states it either way.
  Snowpipe's overview says the storage "can be on a different cloud platform" from the one
  hosting the account [S2]. The GCS auto-ingest page has no cloud restriction (the only one
  named is for internal stages, AWS only) [S1, S2]. **Not settled: slice 2 tries it first.**
  If it fails, the fallback is no longer a key: the Snowpipe REST API accepts workload identity
  federation as well as key pairs [S3], and Google service accounts are a supported WIF provider
  [S5]. A function calling it would hold no secret, which keeps D2's rule without the Secret
  Manager exception.
- **Auto-ingest needs** a GCS notification on `OBJECT_FINALIZE` to a Pub/Sub topic, a **pull**
  subscription (push isn't supported), a notification integration, and, for Snowflake's
  notification service account, Pub/Sub Subscriber on the subscription and Monitoring Viewer on
  the project. The storage integration's service account (a different one) needs
  `storage.buckets.get`, `storage.objects.get` and `storage.objects.list` on the bucket [S1, S7].

**D4, the schema and the producer.**

- Pub/Sub supports Avro 1.11, one top-level type, no imports, at most 300 KB a definition, at
  most 20 revisions a schema [G1, G2]. It doesn't validate defaults. **No page says whether
  logical types, namespaces or custom properties** (`lhs.platform`, `lhs.pii`) are accepted in
  the definition. Avro's spec allows extra properties, and the BigQuery mapping names the
  logical types [G4], but the proof is the apply: Pub/Sub validates a definition when the schema
  is created, so an empty plan after the apply settles it (recorded below).
- **Publish-time validation:** a message that matches no allowed revision is not published, and
  the publish call gets `INVALID_ARGUMENT` [G6]. That is the slice's "refused at publish" test.
- **Revisions and compatibility:** Pub/Sub has no BACKWARD or FORWARD setting. An Avro
  revision must work "as though it is both the reader schema and the writer schema" [G3], which
  amounts to full compatibility, and the console's validation doesn't compare revisions [G3]. A
  topic accepts a range of revisions (first to last), tried newest first [G7]. So ADR 0036's
  major-version rule and CI are the guard for meaning, as on Kafka (ADR 0041), and Pub/Sub's
  rule is stricter than the Glue registry's BACKWARD on types. ADR 0051 records it.
- **The client as an optional extra: yes.** `google-cloud-pubsub` 2.44.1 (with grpcio 1.86.1
  and protobuf 7.37.0) resolves in the simulator's lock beside every existing pin, changing
  none (only `uv.lock`'s resolution markers gain lines). A plain `uv sync` leaves it out, so the
  default environment and its tests don't change. `uv sync --extra gcp` adds it, and
  `PubSubSink` imports it only when used.

**D8, prices** (list prices, USD; at this volume every line is far below a cent a day).

- **Pub/Sub** [G13]: $40/TiB of throughput, with the first 10 GiB a month free; a minimum of
  1 KB billed per request (a publish request batches many messages); message storage
  $0.27/GiB-month (only for retained acked messages or topic retention, neither used). **BigQuery
  and Cloud Storage subscriptions are $50/TiB, and their first 10 GiB is not free**, with no
  extra BigQuery ingestion charge. No charge for schemas was found.
- **BigQuery** [G15]: active logical storage $0.000031507/GiB-hour (about $0.023/GiB-month),
  first 10 GiB free; on-demand queries $6.25/TiB, first 1 TiB a month free.
- **Cloud Storage** [G14] (slice 2): Standard in `us-west1` $0.000027397/GiB-hour (about
  $0.02/GiB-month); Always Free covers 5 GB-months, 5,000 Class A and 50,000 Class B operations
  in `us-west1`, `us-central1` and `us-east1`. Class A $0.005, Class B $0.0004 per 1,000.
  Transfer out of Google Cloud to the internet (Snowflake on AWS) $0.12/GiB for the first 10
  TiB, with the free tier's 100 GB a month from North America.
- **Cloud Run functions** [G16] (slice 2 or 4, if any): 2 million requests, 180,000 vCPU-seconds
  and 360,000 GiB-seconds free a month (request-based billing), per billing account.
- **Snowpipe** [S4, S6]: **0.0037 credits per GB, no per-file charge.** The per-1,000-files fee
  ended for Standard and Enterprise on 2025-12-08. Binary files (Avro) are billed at their size
  in storage. Read from Snowflake's Service Consumption Table effective 2026-12-16 (page 17:
  "Snowpipe ... 0.0037 Platform Credits per GB"). **This settles D8's question: the file count
  costs nothing on Snowflake's side, so the Cloud Storage subscription's batch window is a
  latency choice, not a cost one.** Snowflake charges no ingress; GCS's egress applies [S6].
- **The budget** [G8]: creating one needs `billing.budgets.create` (Billing Account
  Administrator or Billing Account Costs Manager), and the Cloud Billing Budget API supports it,
  so Terraform can create it when the owner, who created the billing account, runs the apply.
  Budgets alert and don't cap spending.
- **Expected for slice 1:** about 2,200 messages a landing day, around 1 MB, so Pub/Sub's publish
  side falls inside the free 10 GiB, and the BigQuery subscription bills about $0.00005 a day.
  In practice, nothing.

### What was built (2026-12-16)

- **`docs/runbooks/gcp.md`:** the owner's steps: install `gcloud`, sign in, find out whether
  there is an organization (D2 above), create the project, link billing, application-default
  credentials, the three bootstrap APIs, Terraform settings. No step handles a password,
  billing detail or key.
- **`terraform/gcp`** (google provider `~> 8.12`, state in the AWS state bucket under
  `gcp/terraform.tfstate`; `validate` passes, no plan yet because there is no project):
  - the APIs, and the org policy behind `enforce_key_policy` (D2 above);
  - schema `lhs.transactions.v2` (`file()` of the generated `.avsc`, AVRO) and topic
    `lhs-transactions` (BINARY);
  - dead-letter topic `lhs-transactions-dead` **with a subscription of its own**, kept seven
    days. A topic with no subscription drops what it receives, so without one a dead-lettered
    message would just vanish;
  - dataset `lhs_gcp` and table `transactions_raw`, **with columns derived in HCL from the
    `.avsc`** (each `["null", T]` field to a NULLABLE column through a type map that fails the
    plan on an unmapped type), plus `write_metadata`'s four columns; partitioned by
    `publish_time`, clustered by `_landing_date`;
  - subscription `lhs-transactions-bq` (`use_topic_schema`, `write_metadata`,
    `drop_unknown_fields = false`, dead letter after 5 attempts, the minimum: a table error
    doesn't heal by retrying);
  - Pub/Sub's service agent: `bigquery.dataEditor` on that one table, publisher on the
    dead-letter topic, subscriber on the one subscription;
  - `lhs-check`, a keyless service account with `bigquery.dataViewer` on `lhs_gcp` and
    `bigquery.jobUser`, which the owner may impersonate (`serviceAccountTokenCreator` on it
    alone). So `gcp check` reads with a read-only identity and no key, which answers D2's "a
    read-only identity for `gcp check`";
  - the $10 monthly budget at 50/90/100% (`create_budget`, in case the owner's billing role
    doesn't allow it).
- **`sim stream --sink pubsub`:** `PubSubSink` behind `Sink`, in the simulator, with
  `google-cloud-pubsub` as the optional `gcp` extra. `AvroEncoder` with no version id writes
  the plain body. A test pins that each Pub/Sub message is exactly the Kafka v2 value without
  its 18-byte header. `--create-only` checks, and never creates: the topic must exist, be
  BINARY, and its schema's latest revision must equal the producer's definition (as
  `resolve_version_id` does on Kafka). `--sink kafka` stays the default, and the simulator's
  273 tests pass unchanged.
- **`gcp/` (`lhs_gcp`):** `gcp check` (D6; BigQuery side) and `gcp refuse` (two messages that
  break the contract: `mcc` retyped to long, as the Glue registry refused in phase 3, and a JSON
  value; passes only if both get `INVALID_ARGUMENT`). The comparison compares multisets of
  canonical row keys after removing duplicate `message_id`s. Landing's own duplicate rows must
  all arrive, and a row published twice under two message ids fails as extra. It agreed with
  itself on a real local landing day (2026-11-04, 2,225 rows).
- **Tests and CI:** 22 tests in `gcp/` (no network, no Google credentials), including the
  contract wiring: Terraform's `contract_path` resolves to `expense_sim.avro.SCHEMA_PATH`, the
  schema is `file()` of it with AVRO and BINARY, and every Avro type in it has a BigQuery
  mapping. The simulator gains 5 Pub/Sub tests. CI adds `gcp` to the Python matrix and
  `terraform/gcp` to `validate`.

### The apply (2026-12-16)

- Project `lakehouse-showcase`, under the owner's Cloud Identity organization (D2 above). Two
  things the runbook now knows about, found by checking before the apply: the new billing account
  stayed closed until Google's trial prepayment went through, and the owner had only
  Organization Administrator, which grants roles but can't set org policies, so they granted
  themselves `roles/orgpolicy.policyAdmin` on the organization (it isn't offered on a project's
  IAM page).
- `terraform apply`: 24 added, 0 changed, 0 destroyed. The next `plan` was empty, so **Pub/Sub
  took the generated `.avsc` as it is** (D4 above): the schema's stored definition equals
  `contracts/kafka/lhs.transactions.v2.avsc` as JSON (revision `ee3b21ef`), and the topic uses
  it with BINARY encoding.
- The guard is on: `gcloud org-policies describe iam.disableServiceAccountKeyCreation --project
  lakehouse-showcase` shows `enforce: true`, set on the project and effective. `lhs-check` has
  no user-managed keys.
- The BigQuery subscription is `ACTIVE`, writing state `ACTIVE`.

### Done when: passed (2026-12-16)

- **One replayed day in BigQuery.** `sim stream --sink pubsub --project lakehouse-showcase
  --create-only` resolved the topic (`exists, schema lhs.transactions.v2 @ee3b21ef`). Then
  `--from 2026-11-04 --landing s3://lhs-<acct>-landing --speed 0` (read-only AWS credentials):
  2,225 messages, 2,225 delivered in 4.4 s, 0 failed, 0 undelivered.
- **`gcp check` passes.** `gcp check --from 2026-11-04 --landing s3://lhs-<acct>-landing`, as
  `lhs-check` by impersonation (no key): `2026-11-04 bigquery: ok  landing 2,225  bigquery
  2,225`. Row for row on every data column, no duplicate deliveries to report.
- **A message that breaks the schema is refused at publish.** `gcp refuse`: both probes got
  `400 INVALID_BINARY_AVRO_MESSAGE` from Pub/Sub, checked against revision `ee3b21ef`:
  `mcc-as-long` (a record with `mcc` retyped to long: "Ran out of data while parsing bytes")
  and `json` (a JSON body: "Invalid length"). Nothing reached the dead-letter subscription.
- **Cost: measured in slice 3** (replacing this slice's estimate): slice 1's replay published
  2,225 messages, about 1 MB, and the BigQuery subscription delivered them; with slice 2 and 3's
  traffic, all of phase 5 was about $0.0005 of Google usage at list prices before free tiers
  ("As built: slice 3", Cost; `docs/cost.md` section 3c). Cloud Billing for 2026-12-16 is still
  to be read when the day closes.

### After review: publisher retries (2026-12-16)

D6 says duplicate deliveries are reported, not failed. As first built, `gcp check` removed
copies by `message_id` only. But when the Pub/Sub client re-publishes after a transient error
and the first attempt had landed, the copy gets a new message id, so the check counted it as an
extra row and failed, the same verdict as replaying the day twice.

- `sim stream --sink pubsub` now stamps one `replay_id` per run (a UUID, printed at the start)
  on every message, beside `transaction_id`. It is outside the seeded generators: it is not data.
- `gcp check` reads it from `attributes` (`JSON_VALUE`, as `_replay_id`). A message is its
  `replay_id` with `_event_seq`, the row's place in its day. Copies of one message are removed
  and reported with their message ids. The same rows under another `replay_id` are a second
  replay and fail as extra. A row without `replay_id` (2026-11-04's, published before it
  existed) is its message id alone, as before. Re-run on 2026-11-04: ok, 2,225 and 2,225.
- Why not dedupe on the data alone: landing has identical rows of its own (ADR 0008), which
  must both arrive, so the data can't say which copy is a retry. Why not the client's own
  dedup: Pub/Sub publishing has no idempotency key, and exactly-once delivery applies to pull
  subscriptions, not to what the publisher sends.

## As built: slice 2

### Auto-ingest from GCS on an AWS-hosted account: it works (2026-12-16)

Slice 1 left this open: no Snowflake page says whether an account hosted on AWS can auto-ingest
from Cloud Storage [S1, S2]. Tried first, before anything else was built:

- **The integration.** On the trial (AWS us-east-2), `CREATE NOTIFICATION INTEGRATION ...
  NOTIFICATION_PROVIDER = GCP_PUBSUB` succeeded, and `DESC` showed a Google service account of
  Snowflake's (`GCP_PUBSUB_SERVICE_ACCOUNT`, in a project named for the AWS region). A probe
  integration, created and dropped, got the same account as the real one later, so it is fixed
  per Snowflake account.
- **The load, end to end.** After the apply, the first replayed day's seven files were announced
  by Cloud Storage, pulled by Snowflake and loaded by the pipe, every one `Loaded` in
  `COPY_HISTORY`, with no function anywhere.
- **So D3's fallback is not built.** A Cloud Run function calling Snowpipe's REST API would
  repeat what auto-ingest does: code with no job (D3). Its job moves to slice 4's freshness
  checker, as D3 planned. ADR 0050 records it.

Two ordering facts, from [S1] and confirmed here: `CREATE PIPE` fails until Snowflake's service
accounts hold their grants, so Snowflake's side is two steps around one apply; and the
notification must be `JSON_API_V1` (Snowpipe discards a message with no payload, silently).

### What was built

- **`terraform/gcp/storage.tf`:** bucket `<project>-lhs-landing` (uniform access, public access
  prevention enforced, no versioning, deleted after 30 days); subscription
  `lhs-transactions-gcs` (Avro, `use_topic_schema`, `write_metadata`, prefix `transactions/`,
  suffix `.avro`, `max_duration` 60 s, `max_bytes` 100 MiB, dead letter after 5 attempts);
  Pub/Sub's service agent with Storage Object Creator and Storage Legacy Bucket Reader on the
  bucket only [G5] and Subscriber on the new subscription (to forward dead letters [G7]); the
  `OBJECT_FINALIZE` notification on the prefix, its topic `lhs-gcs-notify` (Cloud Storage's
  service agent may publish there and nowhere else) and Snowflake's pull subscription
  `lhs-gcs-notify-snowflake` (7-day retention).
- **`terraform/gcp/snowflake.tf`:** Snowflake's two service accounts, from `terraform.tfvars`
  (`snowflake_gcs`, printed by `sf setup gcp-trust`). The storage integration's gets a custom
  role with exactly `storage.buckets.get`, `storage.objects.get` and `storage.objects.list` on
  the bucket: no predefined role is exactly that, and the stage never writes or purges. The
  notification integration's gets Subscriber on its subscription and Monitoring Viewer on the
  project [S1].
- **Domain restricted sharing (found by the apply).** The organization, created after
  2024-05-03, enforces `iam.allowedPolicyMemberDomains` by default with only its own customer
  allowed [G17]. Every grant to Snowflake's accounts was refused ("do not belong to a permitted
  customer"). The legacy constraint takes customer IDs, never one principal, and Snowflake's
  isn't ours to know. **The owner chose (2026-12-16)** to replace it on this project only with
  the managed constraint `iam.managed.allowedPolicyMembers`: our organization's principal set
  plus exactly Snowflake's two service accounts, and (after review, below) our two Google
  service agents by name. The legacy constraint is set to allow all on the project, the managed one enforced;
  `gcloud org-policies describe --effective` shows both. The grants still failed for a few
  minutes after the policies were set (propagation), then applied. Rejected: switching the
  constraint off on the project (anyone could be granted anything), and lifting it around each
  apply (Google's documented workaround: every later change to those grants becomes three
  manual steps).
- **The batch window: one minute, a latency choice.** Snowpipe bills 0.0037 credits per GB with
  no per-file charge [S4], and Cloud Storage's Class A writes cost $0.005 per 1,000 [G14], so
  the window's cost is nothing either way. One minute is the minimum. Pub/Sub writes several
  files per window in parallel: 2,438 messages became seven files of 220-290 KB.
- **`snowflake/sql/30_gcp.sql`**, applied by `sf setup gcp-trust` (the storage and notification
  integrations, then prints `snowflake_gcs`) and `sf setup gcp` (database `LHS_GCP`, file format,
  stage, table `RAW.TRANSACTIONS`, pipe, role `LHS_GCP_CHECK`). `lhs_sf.gcp` generates the
  table's columns and the pipe's `SELECT` from the `.avsc`, failing on an unmapped Avro type,
  as the HCL type map does for BigQuery. All `IF NOT EXISTS`: `CREATE OR REPLACE PIPE` would
  drop the load history and reload every file in the bucket.
- **How Snowflake reads Avro (checked on a file of the contract's schema, 2026-12-16):**
  `USE_LOGICAL_TYPE` is a Parquet option and is refused for Avro. Snowflake applies the
  `decimal` logical type itself (`DECIMAL` in the VARIANT), but gives `timestamp-micros` and
  `date` as the plain long and int. So the pipe converts those two
  (`TO_TIMESTAMP_NTZ(n, 6)`, `DATEADD(day, n, '1970-01-01')`), `publish_time` included, into
  zone-less UTC (ADR 0019).
- **`LHS_GCP_CHECK`:** USAGE on the warehouse, database, schema, stage and file format, SELECT on
  the table, MONITOR on the pipe. Granted to ACCOUNTADMIN like `LHS_ANALYST`; `gcp check`
  connects with it and runs `USE SECONDARY ROLES NONE`, so the session holds it alone. Tried:
  insert, delete and `ALTER PIPE ... REFRESH` refused, `SNOWFLAKE.ACCOUNT_USAGE` not visible.
- **`gcp check`** reads Snowflake with the same comparison and dedup rules as BigQuery
  (`replay_id` with `_event_seq`, else `message_id`), and adds the pipe's refused files: each
  file not `Loaded` in `COPY_HISTORY` (14 days) is read from the stage for its `_landing_date`
  values, and fails exactly those days; an unreadable one fails every day. A day passes only
  when both warehouses pass; `--side` narrows it. ADR 0052.
- **Found on the first real run:** the Snowflake connector hands `NUMBER(18,2)` to Arrow as a
  float by default, so every row differed from landing by representation (`33.93` against
  `33.930000000`). The check now connects with `arrow_number_to_decimal=True`: money is compared
  exactly, never rounded.
- **Tests:** `gcp/` 33, 36 after review (the Snowflake reader faked: both sides pass, one side failing fails the
  day, refused files fail only their days, unreadable ones every day, `--side`, both probes are
  valid for the topic's schema); `snowflake/` gains the 30_gcp.sql rendering, column order,
  type map and read-only grants. No network, no credentials.

### Done when: passed (2026-12-16)

- **The day on both sides.** 2026-11-05, not 11-04: 11-04 was replayed in slice 1, before the
  Cloud Storage subscription existed, so a second replay would rightly fail BigQuery as extra
  rows. `sim stream --sink pubsub --from 2026-11-05 --speed 0`: 2,438/2,438 delivered in 1.4 s.
  Seven files closed a minute later, Snowpipe received them about 4.5 minutes after that (the
  channel's first pull; later notifications arrived within 20 s) and loaded them in 27 s. Then
  `gcp check --from 2026-11-05`:
  `2026-11-05 bigquery: ok  landing 2,438  bigquery 2,438` and
  `2026-11-05 snowflake: ok  landing 2,438  snowflake 2,438`, pipe RUNNING, nothing pending.
  Checking 11-04 too fails Snowflake's side (`snowflake 0  missing 2,225`), as it must.
- **A second load of the same file loads nothing.** Two ways, both through the pipe:
  `ALTER PIPE ... REFRESH` re-sent all seven files (`SENT` for each), and one file was
  overwritten with its own bytes (same MD5, new generation), so Cloud Storage announced it again
  and Snowflake forwarded it (`lastForwardedFilePath`). Afterwards: still 2,438 rows, 2,438
  distinct message ids, and one `COPY_HISTORY` entry per file. Snowpipe keys its load history
  on the file's path, and skips a path it loaded within 14 days [S1].
- **A bad message reaches the dead-letter topic, recorded.** Slice 1's refusals never reach a
  subscription, so this needs a message the schema accepts and delivery can't store.
  `gcp dead-letter` publishes the commonest real one: **nanoseconds in a `timestamp-micros`
  field** (Java's `Instant`, Go's `UnixNano`). It is a valid long, so Pub/Sub accepts it, and
  it means the year 58,926, past BigQuery's last TIMESTAMP (9999-12-31). The BigQuery
  subscription failed it five times, and 106 s after publishing it was on
  `lhs-transactions-dead` with `CloudPubSubDeadLetterSourceDeliveryCount = 5`,
  `CloudPubSubDeadLetterSourceSubscription = lhs-transactions-bq` and BigQuery's reason,
  `Timestamp field value is out of range: 1797379200000000000 on field authorized_at.` It has
  `_landing_date` 2000-01-01, a day no replay publishes, so no checked day is touched.
- **Found by that probe: the two warehouses disagree on what fits.** Snowflake loaded the same
  message without complaint: its `TIMESTAMP_NTZ` stores `58926-09-06 00:00:00` (an earlier
  "out of range" was the Python client converting the result, not Snowflake). So the
  dead-letter topic sees only BigQuery's refusals, and Snowflake's raw table keeps what
  BigQuery refused. For a replayed day `gcp check` still catches it: it compares every data
  column with landing, so a row whose value differs (or that landing doesn't have) fails the day
  on Snowflake's side, whatever the warehouse accepted. What goes unnoticed is only data with no
  landing counterpart on a day nobody checks, as this probe's own row is (2000-01-01). On the
  live path that would be a producer bug, and the dead-letter alert (slice 3) sees BigQuery's
  side of it at once.
- **And the other way: a file the pipe refuses** (not required by the slice, but the
  refused-file rule had to be seen working). `gcp pipe-refusal` publishes 10^17 in `amount`, as
  a producer on `decimal(38,2)` would: Avro's binary decimal carries no precision, so the bytes
  fit the topic's `decimal(18,2)` and Pub/Sub accepts them. BigQuery's NUMERIC (29 integer
  digits) stored it; Snowflake's `NUMBER(18,2)` (16) refused the file 103 s after publishing:
  `Load failed`, `Number out of representable range: type FIXED, value
  100000000000000000.00`. The check read the refused file's landing days from the stage as
  exactly {2000-01-02} (`gcp pipe-refusal` now asserts that set, not just that the next day is
  clear), and the final `gcp check --from 2026-11-05` passed on both sides with
  `1 refused in 14 days` in its header.

### The probes' rows stay (2026-12-16)

The probes leave three things behind, on landing days no replay publishes:

- **Snowflake** holds the nanoseconds row (`_landing_date` 2000-01-01, `authorized_at`
  58926-09-06), which BigQuery dead-lettered.
- **BigQuery** holds the 10^17 row (`_landing_date` 2000-01-02), whose file Snowflake refused.
- **`COPY_HISTORY`** shows that refused file (`Load failed`, and a failed manual reload, below)
  until about 2026-12-30, so `gcp check` prints `1 refused in 14 days` until then. It fails only
  2000-01-02, which nobody checks.

Raw keeps them, as it keeps everything that arrived (D5), and they are evidence for the record.
Nothing needs to exclude them today: `gcp check` reads replayed days only, and nothing reads the
raw tables yet. Every probe message carries a `probe` attribute (`nanos-in-micros`,
`decimal-38-in-18`) in `attributes`, so a later model on either table excludes them with
`attributes.probe IS NULL` (or deletes them deliberately), rather than by date. For slice 3: the
dead-letter probe's message was acknowledged on `lhs-transactions-dead`, so nothing stale sits
there to fire the new alert; its test needs a fresh probe (`gcp dead-letter`), and the refused
file above will not trigger a dead-letter alert (Snowpipe refusals don't reach Pub/Sub).

### After review (2026-12-16)

- **Service agents under the managed constraint.** Google's page lists "all service agents
  associated with resources in your organization" among what an organization principal set
  allows, but says it without tying it to `iam.managed.allowedPolicyMembers`, and its legacy
  section says service agents "aren't considered part of your organization" [G17, read
  2026-12-16, no update date shown]. Every binding to Pub/Sub's and Cloud Storage's agents had
  been made while the legacy policy still applied, so the managed one had never been tested on
  them, and `terraform/gcp` must rebuild from nothing (ADR 0012). So both agents are now named in
  `allowedMemberSubjects`, rather than resting a rebuild on an unsettled reading. Apply (owner's
  OK): 0 added, 1 changed, 0 destroyed; the next plan empty; the effective policy lists the
  four accounts. Not tested by a destroy, which wasn't wanted.
- **Recovering a file the pipe refused.** `ALTER PIPE ... REFRESH` never retries a failed file:
  it stays in the pipe's load history [S8]. The recovery is a manual `COPY INTO` of that file
  with the pipe's own statement, once the cause is fixed: `sf gcp-reload <file>` reads the
  pipe's definition (`DESC PIPE`), adds `FILES = (...)`, refuses a file some load already
  `Loaded` (a manual COPY doesn't read the pipe's load history, so it would load it twice
  [S8]), and runs it with the pipe's `ON_ERROR = SKIP_FILE`. A manual load's own history (64
  days) then stops a second manual load of the same file [S9]. `gcp check` counts a refused
  file as recovered once any load of it (pipe or manual) is `Loaded`; a manual attempt that fails
  doesn't count. The runbook has the steps; ADR 0052 says the path exists. Proved on the
  2000-01-02 file only: `sf gcp-reload` into the real table failed exactly as the pipe had
  (`LOAD_FAILED`, `Number out of representable range`, 0 rows; `COPY_HISTORY` now shows the
  pipe's and the manual entry), so the day stays refused, as it should; and the same generated
  statement, with `amount` widened to `NUMBER(38,2)` as a contract major version would do, loaded
  the row into a temporary table (`LOADED`, 1 row, `amount` 100000000000000000.00), so the path
  works once the cause is fixed. The real table has no 2000-01-02 rows. The cause here can't be
  fixed without a major version (ADR 0036), so the real table isn't recovered.

### Cost

- **Snowflake (trial credits):** the pipe used 0.0000059 credits for 1.7 MB in 8 files
  (`PIPE_USAGE_HISTORY`), about $0.00002. Warehouse time for `sf setup`, the checks and the
  probes was a few minutes of X-Small, which metering hadn't shown when this was written: well
  under 0.1 credit ($0.30). (`LHS_WH` is adaptive, billed per query: "As built: slice 4".) The whole trial since sign-up, from `ACCOUNT_USAGE.METERING_HISTORY`
  on 2026-12-16: 2.68 credits of Cortex (phase 4 slice 5), 0.57 of warehouse, 0.0002 of pipe:
  about 3.25 credits, $9.75 of the $400. The trial ends about 2027-01-08.
- **Google:** under 2 MB through the Cloud Storage subscription ($50/TiB: nothing), ten object
  writes (nine files and one overwrite), 1.7 MB stored, ten notification messages, egress of
  about 2 MB to Snowflake on AWS (inside the free 100 GB). Nothing measurable. **Slice 1's figure is still an estimate:**
  on 2026-12-16 Cloud Billing hadn't closed the day (it lags up to a day), so the measured
  number for both slices goes into `docs/cost.md` in slice 3, from Billing > Reports for
  2026-12-16.

## As built: slice 3

### The alerts (D7, ADR 0054)

- **`terraform/gcp/alerts.tf`:** one email notification channel (`alert_email`, defaulting to
  `owner_member`'s address, both in `terraform.tfvars` only) and two alert policies, each
  emailing when an incident opens and when it closes, auto-closing after 30 minutes without
  data. Apply (owner's OK): 4 added (the monitoring API, already on, as its own resource; the
  channel; the two policies), 0 changed, 0 destroyed; the next plan empty.
  - **"lhs: Pub/Sub subscription stalled"** (WARNING): `oldest_unacked_message_age_by_region`
    above 600 s for 60 s on `lhs-transactions-bq`, `lhs-transactions-gcs` or
    `lhs-gcs-notify-snowflake`, per subscription.
  - **"lhs: message dead-lettered"** (ERROR): `dead_letter_message_count` from either delivery
    subscription, summed over a rolling 5 minutes, above 0.
  - Both treat missing data as not violating: a quiet topic opens nothing.
- **Why these thresholds, and why one event raises one alert:** ADR 0054. In short: normal
  backlog age is under two minutes, a poison message is dead-lettered in about two, a lost grant
  or missing table holds messages without dead-lettering any (Pub/Sub's Cloud Storage and
  BigQuery troubleshooting pages [G18]), and 10 minutes is a thousandth of the 7-day retention.
- **Snowflake's notification subscription is watched too.** Seen during the drill: after an idle
  hour Snowflake took about 4 minutes to pull a file announcement (194 s old at its last sample),
  as in slice 2 (4.5 minutes). Under the 10 minutes, so a cold channel doesn't open an incident;
  a stopped pipe or an ended trial does.
- **No function, so no function-error alert. No Snowflake alert object** (ADR 0054): it would
  bill a schedule while idle and end with the trial on about 2027-01-08; a paused or broken
  pipe already shows as a stall on `lhs-gcs-notify-snowflake`. The gap left, stated in the ADR:
  a file the pipe refuses raises no alert; `gcp check` fails its days.
- **A side effect found by the first plan:** adding the monitoring API to the shared
  `google_project_service.this` set deferred the data sources that depend on it to apply time,
  and the plan wanted to replace Cloud Storage's publisher grant and update the org policy,
  though nothing about them had changed. The API got its own resource instead; the plan then
  touched only the four new resources.

### Done when: both alerts fired and cleared (2026-12-16)

The owner forwarded each email as a screenshot; what they show is recorded here (incident times
in UTC from the emails, everything else from the commands). Each email is headed "Alert firing"
or "Alert recovered", names the policy, the condition and the subscription, and carries the
policy's runbook text.

| Alert | What made it fire | Opened | Recovered | Email says |
|---|---|---|---|---|
| lhs: message dead-lettered (ERROR) | `gcp dead-letter`: published 21:42:47, on `lhs-transactions-dead` after 106 s (5 attempts, BigQuery's "Timestamp field value is out of range") | 21:51 | after 4 min 2 s, about 21:55 | "Dead letter message count is above threshold of 0 with a value of 1", `subscription_id: lhs-transactions-bq`; then "below threshold of 0 with a value of 0" |
| lhs: Pub/Sub subscription stalled (WARNING) | the stall drill, below | 22:08 | after 13 min 8 s, about 22:21 | "Oldest unacked message age by region is above threshold of 600 with a value of 700", `subscription_id: lhs-transactions-gcs`; then "below threshold of 600 with a value of 0" |

- **Dead letter:** 8.5 minutes from publish to email, inside the 5-10 minutes the metric and
  evaluation delays predict once the message is forwarded (ADR 0054). The probe is on landing
  day 2000-01-01, which no replay publishes; Snowflake stored its row, as in slice 2.
- **The stall drill** (each apply with the owner's OK):
  1. `drill_stall_gcs = true`: 0 added, 0 changed, 1 destroyed (Pub/Sub's Object Creator on the
     bucket), 21:47 UTC. Two minutes later for IAM to settle.
  2. `gcp stall-drill` published one valid message (landing day 2000-01-03, `probe =
     stall-drill`) at 21:50:17. BigQuery stored it at once. The Cloud Storage subscription went
     to `RESOURCE_ERROR` and kept the message: its age passed 600 s at 22:03 and the email came
     at 22:08. Nothing was dead-lettered, as Pub/Sub's troubleshooting page says [G18].
  3. `drill_stall_gcs = false`: 1 added, 22:09:16; the next plan empty. The subscription was
     `ACTIVE` again at 22:13:16 (four minutes of IAM propagation), wrote the file at 22:14, and
     Snowflake loaded it at 22:18 (`Loaded`, one row): `stall-drill` passed with BigQuery after
     1 s and Snowflake after 1,704 s. The incident closed about 22:21.
  4. `gcp check --from 2026-11-05`: `bigquery: ok  landing 2,438  bigquery 2,438` and
     `snowflake: ok  landing 2,438  snowflake 2,438`, pipe RUNNING, nothing pending.
- **What the drill showed besides the alert:**
  - The age metric started late: 40 s at 21:53 for a message published at 21:50:17, so on an
    error-state subscription the oldest-unacked age seems to count from about when delivery
    started failing, not from publish (an observation; no page says so). It adds up to three
    minutes to the 10, which the threshold has room for.
  - **Messages were stored in `us-south1`, not `us-west1`** (the incident's `region` label).
    The topic has no message storage policy and the organization no resource-location policy,
    so Pub/Sub keeps messages in the region nearest the publisher, here the owner's machine.
    D1 says regional resources go in `us-west1`; a topic's `message_storage_policy` with
    `allowed_persistence_regions = ["us-west1"]` holds messages there too. **Pinned the same
    day** (the owner's choice): all three topics (`lhs-transactions`, `lhs-transactions-dead`,
    `lhs-gcs-notify`), apply 0 added, 3 changed in place, 0 destroyed; the next plan empty, and
    `gcloud pubsub topics describe` shows `us-west1` for each. Persistence only, without
    `enforce_in_transit`: a publish from anywhere is still accepted and stored in us-west1. Not
    yet seen on a message: the next publish's `region` label in the metrics should say
    `us-west1`.
  - Snowflake's notification channel was cold again: the drill's file was loaded four minutes
    after it was written, and the dead-letter probe's announcement sat 194 s before Snowflake
    pulled it. Both under the stall threshold.
  - The first drill polled Snowflake every 30 s and, it was thought, kept `LHS_WH` up for 28
    minutes; it now checks every 5 minutes (cost, `docs/cost.md` section 3c). **Corrected in
    slice 4:** `LHS_WH` is an adaptive warehouse, billed per query; those 63 queries used 0.035
    credits ("As built: slice 4").
- **The probes' rows**, added to those slice 2 listed: Snowflake holds a second nanoseconds row
  (2000-01-01) and the stall drill's row (2000-01-03); BigQuery holds the stall drill's row. All
  carry a `probe` attribute.

### Cost: measured (2026-12-16)

`docs/cost.md` section 3c replaces slice 1's estimate. From Cloud Monitoring's usage metrics at
list prices, because Cloud Billing hadn't closed the day when read: all of phase 5 so far (4,667
messages) is about $0.0005 of Google usage before free tiers and $0.0002 after, nearly all the
two export subscriptions (no free tier) and egress to Snowflake. Snowpipe used 0.0000059
credits. The Snowflake side's real cost is warehouse time around the path: 0.434 credits on
2026-12-16 to 22:00 UTC (checks, set-up, probes, the drill's polling, and reading
`ACCOUNT_USAGE` on `COMPUTE_WH`), about $1.30 of trial credit. Idle, the path costs under a cent
a month, and about $1 a month for the alert policies from 2027-09-01 at the earliest. **Still
to read:** Billing > Reports for 2026-12-16, project `lakehouse-showcase`, once the day closes
(from 2026-12-18), to put the billed figure beside the measured one.

## As built: slice 4

### The verify items (read 2026-12-16)

D7 said to build the function only if both identity checks passed. Both did, from the vendors'
pages and (for Snowflake's token) the connector's own code. No page showed a "last updated"
date, so the read date is the date.

**(a) AWS accepting a Google service account's ID token: passes.**

- Google is a provider AWS federates with natively: the trust names `"Federated":
  "accounts.google.com"` and needs no `aws_iam_openid_connect_provider` [A2].
- For Google, AWS sets three condition keys from the token [A1]: `accounts.google.com:aud` from
  `azp` when the token has one (otherwise from `aud`), `accounts.google.com:oaud` from `aud`,
  and `accounts.google.com:sub` from `sub`. "When the `azp` field is set, the `aud` field
  matches the `accounts.google.com:oaud` condition key."
- A service account's ID token sets `azp`, so `:aud` is the account's unique id, `:oaud` the
  audience the caller asked for, and `:sub` the unique id again; AWS's own walk-through pins all
  three with `StringEquals` [A2]. So the role's trust is pinned to one service account by its
  numeric unique id (never reused, unlike an email) and to one audience, `lhs-freshness-aws`.
- `AssumeRoleWithWebIdentity` needs no AWS credentials (the token is the proof), and the member
  account's region SCP exempts `sts:*` (`terraform/org/organization.tf`).

**(b) Snowflake's workload identity federation for a Google service account: passes on the
docs and the connector; settled on the trial by the first login.**

- A Snowflake user of `TYPE = SERVICE` with `WORKLOAD_IDENTITY = (TYPE = GCP SUBJECT =
  '<unique id>')` [S10, S11]. For GCP, SUBJECT is "the uniqueId property of the service account
  ... 10 to 30 digits" [S11], unique across the account.
- The Python connector connects with `authenticator='WORKLOAD_IDENTITY'` and
  `workload_identity_provider='GCP'` (minimum 3.17.0; ours is 5.4.0) [S10, S12]. No page says
  where the token comes from or for which audience. The installed connector's Rust core
  (`sf_core/src/rest/snowflake/workload_identity/gcp.rs`, strings in the 5.4.0 wheel) calls
  `.../computeMetadata/v1/instance/service-accounts/default/identity?audience=` on the metadata
  server, with `snowflakecomputing.com` as the audience, so a Cloud Run function's attached
  service account is the identity, with nothing to configure.
- **Limits and restrictions:** the guide lists no edition, trial, cloud-hosting or region
  restriction for GCP (the only cloud limit named is Azure sovereign clouds) and no preview
  label [S10]. Nothing says either way whether an AWS-hosted account accepts a GCP identity, as
  slice 2's auto-ingest question was open until tried. So the first login from the deployed
  function settles it, before the alert is turned on (recorded under "Done when").

### The owner's decisions (2026-12-16)

Put to the owner with options. All four recommendations accepted:

1. **"Fresh" is per-day agreement on what was replayed**, not "newest day per cloud". AWS's
   `done/` markers are a watermark moving with the batch pipeline (only 2026-12-06, 12-07 and
   12-08 exist; a backfill writes one marker for its last day, ADR 0023), while the warehouses
   hold only replayed days (2026-11-04 in BigQuery only, 2026-11-05 in both). Newest-per-cloud
   would disagree for good. The rules: every replayed day (probes excluded) that has settled
   (newest publish 30 minutes old) has the same distinct-message count in BigQuery and Snowflake,
   and AWS's newest marker is on or after it. 2026-11-04 is exempt from the count comparison.
2. **Hourly** (at :17 UTC).
3. **The drill holds Snowflake back:** `drill_stall_gcs = true` (slice 3's switch), replay a new
   day, 2026-11-06, which reaches BigQuery and not Snowflake; then `false`, and Snowflake loads
   it. The stall alert fires as well, which is expected.
4. **The trial's end is a date,** `snowflake_until`, default 2027-01-08; after it Snowflake is
   `retired`. If the $400 credit runs out first, Snowflake becomes unreachable early: the alert
   text and the runbook say to set `snowflake_until` to that day.

### LHS_WH is an adaptive warehouse (found 2026-12-16)

Costing the hourly run meant knowing what a Snowflake query costs, and the repo's answer (one
minute of an X-Small per resume, ADRs 0047, 0052, 0054) was wrong:

- `SHOW WAREHOUSES` gives `LHS_WH` `type = ADAPTIVE`, with no size, no auto-suspend,
  `query_throughput_multiplier = 9` and `max_query_performance_level = Small`. Adaptive
  warehouses bill each query for the compute it uses, with no idle time [S13]. Two runs of the
  freshness query five minutes apart found its state `ENABLED` throughout, never `SUSPENDED`
  or `STARTED` as a standard warehouse reports.
- **How:** `ACCOUNT_USAGE.QUERY_HISTORY` has only `sf setup objects`' standard `CREATE WAREHOUSE
  ... WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60` (2026-12-09 18:35:23 UTC, run twice) and no
  `ALTER WAREHOUSE` or `SYSTEM$BULK_UPDATE_WH`, and its per-query metering begins that same
  second. So the trial account created it adaptive, though `CREATE WAREHOUSE`'s documented
  default type is `STANDARD` [S13]. The three warehouses Snowflake made at sign-up are standard.
- **Measured** (`QUERY_METERING_HISTORY`, 447 queries by 2026-12-16): median 0 compute credits
  a query, 90th percentile about 0.006, the largest 0.021. Slice 3's stall drill, estimated at
  0.47 credits as "kept up for 28 minutes", was 63 queries for 0.035 credits.
- Corrected where it was stated, with the original claim kept: `docs/cost.md` 3b and 3c
  ("Correction"), phase 4's design and `agent-eval.md`, ADRs 0047, 0052 and 0054 (amendment
  notes), slice 3 above, and the comments in `20_objects.sql`, `lhs_sf/config.py` and
  `lhs_gcp/probe.py`. Totals that came from metering stand.

### What was built

- **`gcp/freshness/`**: the function. `freshness.py` holds the rules (`evaluate`), the two
  constant queries and the log line; `main.py` holds the readers (each takes a client), the
  clients (BigQuery as the runtime account; S3 through `AssumeRoleWithWebIdentity` with a
  metadata-server token; Snowflake with `WORKLOAD_IDENTITY`), and the HTTP entry point `check`.
  It returns 200 for fresh or stale (the verdict is in the log line) and 500 when a cloud can't
  be read. The queries never vary between runs (no bound day, no clock), so Snowflake may answer
  a repeat over an unchanged table from its result cache; the settle rule is applied in Python.
  Its own folder, not `lhs_gcp`: the zip carries three clients and no simulator. Tests:
  `gcp/tests/test_freshness.py`, 21 tests with fake clients (today's state is fresh; Snowflake
  held back, a refused file, AWS behind, no marker are stale; an unreadable cloud is an error; a
  settling day isn't judged; retirement starts the day after `snowflake_until` and never
  connects; the log line the metric reads).
- **`terraform/gcp/freshness.tf`** (behind `freshness_enabled`, `freshness_paused`): six APIs
  in their own resource set (slice 3's finding about `google_project_service.this`); service
  accounts `lhs-freshness` (Data Viewer on `lhs_gcp`, Job User), `lhs-freshness-build` (logs,
  read the source bucket, push to one repository) and `lhs-freshness-invoker` (`run.invoker` on
  the function only); the source bucket and zip (named by its MD5, so a code change redeploys);
  Artifact Registry repository `lhs-functions` keeping three images; the function (512 MiB,
  180 s, one instance at most); the scheduler job (`17 * * * *` UTC, no retries: the next hour
  is the retry); the log-based metric `lhs_freshness_runs` (label `status`); and the policy
  "lhs: clouds disagree (freshness)" on slice 3's channel. The output `freshness_trust` carries
  the unique id and audience to `terraform/lakehouse` and `sf setup`.
- **`terraform/lakehouse/freshness.tf`:** the role `lhs-freshness` (trust above, one-hour
  sessions) with `s3:ListBucket` on the ops bucket for `airflow/done/` only. It exists only
  while `gcp_freshness` is set.
- **`snowflake/sql/40_freshness.sql`**, `sf setup freshness --subject <unique id>`: role
  `LHS_FRESHNESS` (warehouse, database and schema usage, SELECT on the table) and service user
  `LHS_FRESHNESS` with `WORKLOAD_IDENTITY` and no password or key. A test pins that.
- **ADR 0055; runbook section 12.**

### The applies (2026-12-16 to 12-17)

Five applies, each with the owner's OK, and one Snowflake step:

1. `terraform/gcp`, the function paused and its alert disabled. **It failed at the function:**
   Google creates the source bucket `gcf-v2-sources-<number>-<region>` on the first deploy, and
   the build account had no read on it. The grant moved to that bucket (by name, from the project
   number), so **a rebuild on a new project needs two applies** (runbook 12). It also refused an
   absence condition of 0 s (`evaluation_missing_data` needs a duration: 60 s). 1b: the rest.
2. `sf setup freshness --subject <unique id>` (from `terraform output freshness_trust`) (the user, with the owner's OK).
3. `terraform/lakehouse`, the role and its list-only policy (2 added). A hand-run was then fresh
   (11-04 exempt, 11-05 checked, AWS's newest marker 2026-12-08). The same trust refused the
   owner's own Google identity token: only that service account gets in.
4. `terraform/gcp`, unpaused and enabled (2 changed), 05:42 UTC.
5. The drill's two applies (below).

The function's service account has no user-managed key (`gcloud iam service-accounts keys
list --managed-by=user`: none); nothing in Secret Manager; the Snowflake user has no password
or key.

### Done when: passed (2026-12-17)

- **It runs on its schedule:** Cloud Scheduler's job `ENABLED`, `17 * * * *` UTC; every hour
  from 06:17 to 20:17 UTC has its log line (fresh from 17:17 on).
- **No key anywhere:** above. Each cloud is reached by federation: AWS by
  `AssumeRoleWithWebIdentity` on a Google identity token, Snowflake by `WORKLOAD_IDENTITY`,
  BigQuery as the runtime account.
- **It alerts when one cloud's newest day is held back:** `drill_stall_gcs = true` applied at
  05:44:04 UTC; 2026-11-06 replayed at 05:46 (2,498 messages, 0 failed). The 06:17:06 run, the
  first after the day settled, was **stale**: `2026-11-06: bigquery 2,498 messages, snowflake
  0`. The email "lhs: clouds disagree (freshness)" came at **06:22**, and slice 3's stall alert
  on `lhs-transactions-gcs` at 06:03 (expected). The hold was left for 11 hours (until the
  owner's OK): every hourly run stale, no repeat email (notifications only on open and close).
- **The alert clears:** `drill_stall_gcs = false` applied at 16:54:19 UTC. The subscription
  was `ACTIVE` at 16:59:32, wrote the day's two files at 17:00:20, Snowpipe loaded them, and a
  hand-run at 17:04:55 was **fresh** (3 days checked). The stall alert's "recovered" email came
  at about 17:06 (open 11 h 3 min). The 17:17:08
  scheduled run was fresh. The freshness incident's
  "recovered" email came at about **18:11** (open 11 h 49 min): 65 minutes after the last stale
  run, a hand-run at 17:03:41 made before Snowpipe had loaded the day (runbook 12 now says so).
  Six emails in all: the two blips at 05:44, the stall at 06:03, freshness at 06:22, and the two
  recoveries.
- **`gcp check` still passes:** 2026-11-06 and 2026-11-05, BigQuery and Snowflake both equal to
  landing (2,498 and 2,438), pipe `RUNNING`, 0 files pending.
- **The two unplanned emails:** enabling the policy at 05:42, 67 minutes after the last error
  from building, still opened an incident (05:44) that closed 34 s later. The 65-minute window
  isn't a sharp edge; the runbook now says to enable only after two hours of fresh hand-runs.

### Cost: measured (2026-12-17)

In [cost.md 3c](cost.md#3c-what-does-the-gcp-path-cost-phase-5), "The freshness function". In
short: Snowflake 0.031 credits for the first run, then about 0.00004 credits (cloud services
only, from the result cache) for each hourly run over unchanged data; Google's side inside its
free tiers.

## As built: slice 5

### Verify and decide (read 2026-12-17)

Every answer was read on 2026-12-17 from the page named (numbers refer to "Sources"); no page
showed a "last updated" date. Where a page didn't answer, the run or a local test did, and says so.

**The Beam SDK and Python.** `gcp/` runs Python 3.12.16. Beam 2.78.0 is the current release
(2026-11-17 [B1]; 2.79.0 was at RC2 on 2026-12-16, not released), supports Python 3.11-3.14
(PyPI's classifiers and wheels: cp311 to cp314) and is "Supported" on Dataflow until 2027-11-17
[G25]. So 2.78.0 on 3.12, both pinned: Dataflow needs the launcher's Beam version and Python
major.minor to equal the workers' [B5]. Beam didn't lag here, but it does pin around it:
**`apache-beam` 2.78.0 needs `pyarrow < 26` and `protobuf < 7`, and `gcp/`'s lock has pyarrow
26.0.1**, so the pipeline is its own uv project, `gcp/beam/` (`lhs_beam`): a subfolder of `gcp/`
because it is phase 5's code, its own project because the two locks can't be one. The check
stays in `gcp/` (`gcp beam-check`), beside `gcp check`, since it needs landing, BigQuery and
(new) pyiceberg and none of Beam.

**The worker's identity, keyless.** A user-managed worker account needs
`roles/dataflow.worker`; reading a subscription `roles/pubsub.subscriber` ("required to
consume"), with `roles/pubsub.viewer` "recommended"; writing BigQuery `roles/bigquery.dataEditor`
on the table; read and write on the staging and temp bucket. The launcher needs `actAs` on it
(`roles/iam.serviceAccountUser`; the owner's Owner role has it) [G20]. **With an event-time
attribute, Dataflow creates a tracking subscription**, and the worker needs
`pubsub.subscriptions.create`, `.consume`, `.delete` on the project and
`pubsub.topics.attachSubscription` on the topic; Google recommends a custom role of just those
[G21]. Project-wide consume reaches every subscription, Snowflake's notification subscription
included, so those grants exist only in a window (`beam_window`, ADR 0053). The Dataflow service
agent (`service-<number>@dataflow-service-producer-prod...`, `roles/dataflow.serviceAgent`) is
granted "upon first usage" of a job, and Compute Engine's agent
(`service-<number>@compute-system...`) is used too; both get `actAs` on a worker account in the
same project by default [G20]. **The managed member constraint:** no page says whether Google's
own automatic grants pass `iam.managed.allowedPolicyMembers`, the same open question slice 2
settled by naming agents. Both agents are named in `allowedMemberSubjects`.

**Found by looking before building: the default network.** The project has no Compute Engine
API yet, and the organization doesn't enforce `compute.skipDefaultNetworkCreation` (effective
policy: `enforce: false`). Enabling the API would create a `default` network whose firewall
admits SSH and RDP from anywhere. So the project enforces it first (Terraform orders it before
the API), and `lhs-beam` gets its own network: one subnet in us-west1 with Private Google Access,
workers with no external IP, and the internal rule Dataflow's workers need (TCP 12345-12346).
`compute.vmExternalIpAccess`, `requireOsLogin` and `gcp.resourceLocations` are unrestricted;
`iam.automaticIamGrantsForDefaultServiceAccounts` is enforced, which doesn't matter with our
own worker account. With no NAT the workers can't reach PyPI, so the wheel they install declares
no requirements (Google's SDK container already holds Beam 2.78.0 and fastavro).

**Streaming Engine, the machine, the cost.** Streaming Engine is the default for Python
streaming jobs and can't be turned off from SDK 2.45 [G22]; its boot disk defaults to 30 GB
(400 GB without it) [G23]. Google states no minimum machine; shared-core types (`e2-small`,
`e2-medium`) "are not recommended" and outside the SLA [G23]. So **one `n1-standard-1`**, the
smallest standard type (1 vCPU, 3.75 GB), autoscaling off. List prices (Iowa's table; Oregon
is listed without its own rates on the page) [G24]: streaming vCPU $0.069/hour, memory
$0.003557/GiB-hour, Standard PD $0.000054/GiB-hour, Streaming Engine $0.089 per Compute Unit,
billed per second, no free tier. **Expected: about $0.08 an hour for the worker** (0.069 +
3.75 × 0.003557) plus $0.002 for the disk, plus Streaming Engine units, which at a few thousand
messages should be a small fraction of a unit: **about $0.10-0.20 for a window of under an hour.**
Measured after the run (below).

**Drain and event-time windows.** Draining stops reading, "closes any in-process windows and
fires all triggers", advancing the watermark to infinity; windows close "with partial results"
[G26]. So a drain fires every window the job still holds as an on-time pane (or a late pane, if
its on-time pane had fired), which is why Beam has rows for the last ten minutes of the day
where Spark, which never drained, has none. Pub/Sub messages are acknowledged after the first
fused stage processes them [G21]. Exactly-once is Dataflow's default streaming mode, deduplicating
on the message id [G27].

**`spend_by_minute`, read from the code** (`spark/src/lhs_stream/job.py`, `schema.py`, ADR 0034):

- key `(account_id, window_start, status)`, `window_start = date_trunc('minute', updated_at)`
  in a UTC session, one-minute windows; nulls are values (`<=>` in the MERGE);
- counted: parsed messages with `updated_at` (`_valid()`); `_landing_date` null is a parse
  error;
- `events` is `count(1)`, `amount` is `coalesce(sum(amount), 0)` as `decimal(28,2)`: nulls
  ignored, signed. **A refund is negative spend:** the spec makes a refund's amount minus its
  purchase's, and Spark sums it as it is, per status, so `amount` is net;
- watermark: the job's own, `max(previous, latest updated_at in the batch - 10 minutes)`,
  stored in each commit's snapshot summary; a window closes when its end is at or before the
  watermark, and an event is late when its window had closed before its batch started; late
  events go to `late_events`/`late_amount` of the same row, never dropped; open windows have no
  row.

Beam mirrors all of it except the watermark, which is each engine's own (ADR 0053): Spark's 10
minutes exist because Kafka can't say what is unread, and Dataflow reads the backlog's event
times instead. **So the check compares per-key totals, `events + late_events` and
`amount + late_amount` (ADR 0034's identity), exactly, and reports the split.** The local tests
settled what the Beam pages left open [B3]: on the DirectRunner a TestStream gives an
`ON_TIME` pane (index 0) and then one `LATE` pane per late element (indexes 1, 2), discarding.

**The reference: both landing and Spark's own table.** MSK is torn down, so no new day can go
through Spark. Its tables still exist (Glue: `lhs_stream.spend_by_minute`,
`transaction_events`), readable as `lhs-showcase-readonly` with pyiceberg, no Athena.
Comparing with the table alone can't work for every key: Spark leaves a replay's last ten
minutes open (no row), and windows of earlier days that a day's late landing rows fall into also
hold other landing days' events. So `gcp beam-check` requires Beam's totals to equal (a) the rule
applied to landing day D, every key, and (b) Spark's table on its closed windows starting on D
whose events in `transaction_events` all landed on D. **Dry run on 2026-12-07, before anything
was built in the cloud,** with Beam's output faked from landing: 1,661 landing rows, 1,658 keys,
all equal to the rule; Spark's 1,628 closed windows of the day all equal to it; 8 keys still open
in Spark (watermark 23:49:17 UTC); 22 keys on earlier days from late landing rows; 0 keys mixing
landing days.

**The day: 2026-12-07.** Not yet replayed through Pub/Sub (11-04 to 11-06 were), before AWS's
newest `done/` marker (2026-12-08, so the freshness function stays fresh), and **streamed
through Kafka in phase 3 slice 4** (v2, Avro, the same contract): the last day Spark streamed,
so no later landing day adds to its windows, and (b) above runs on real Spark output. It must
also pass `gcp check` on both sides like any replayed day.

### What was built

- **`gcp/beam/`** (`lhs_beam`, Beam 2.78.0 as a dependency group so the wheel requires nothing):
  `spend.py` the aggregate (`SpendByMinute`, no I/O), `pipeline.py` the Dataflow I/O
  (`ReadFromPubSub` on the job's subscription with `timestamp_attribute="event_time"`, streaming
  inserts into the table, `CREATE_NEVER`), `contract.py` (the `.avsc`, read at launch and pickled
  into the decoder). Tests: 5, on the DirectRunner with a TestStream, no network; CI runs them as
  `gcp/beam`.
- **`sim stream --sink pubsub` stamps `event_time`** (ms of `updated_at`; the release time when
  a row has none, since the source needs the attribute on every message).
- **`gcp beam-check`** (`lhs_gcp/spend.py`, `stream_tables.py`, `bigquery.read_spend`): above;
  10 tests on local frames.
- **`terraform/gcp/beam.tf`** and two lines in `snowflake.tf` (the agents); **ADR 0053**.
- **`scripts/beam_window.sh`** `show | start | status | drain`.

### The run (2026-12-18)

Every step below had the owner's OK in chat. Times are UTC.

1. **Window opened.** `terraform apply -var beam_window=true` in `terraform/gcp`: 18 added
   (the APIs, the network, the subscription, the table, the bucket, the account, the custom
   role, the windowed grants), 1 changed (`allowedMemberSubjects` gained the two agents); the
   next plan was empty. **The managed member constraint let Google's automatic grants through**
   with the agents named: the job got its tracking subscription and its worker.
2. **First job, failed: no capacity.** `lhs-spend-20261218-171520` reached `JOB_STATE_RUNNING`
   at 17:15, but us-west1-b had no `n1-standard-1` (`ZONE_RESOURCE_POOL_EXHAUSTED`). Dataflow
   retried that zone 12 times over five minutes, then failed the job (17:21). No VM ever ran;
   its only usage was 0.018 Streaming Engine units. 2026-12-07 had been replayed at 17:16 (1,661
   messages, 0 failed), and the failed job acknowledged none of them. Three things the script
   learned (commits `02890f5`, `1875932`): its "job already active" guard read a failed `gcloud`
   (an expired login, earlier) as "no job"; it took `JOB_STATE_RUNNING` for "running", which
   comes before any worker; and it had no way to pick a zone or to relaunch without seeking
   away a day already replayed. So `start` now fails closed on the job list, waits for a
   running worker VM, and takes `BEAM_ZONE` and `BEAM_KEEP_BACKLOG=1`.
3. **Second job.** `BEAM_ZONE=us-west1-a BEAM_KEEP_BACKLOG=1 scripts/beam_window.sh start`:
   `lhs-spend-20261218-191640` launched at 19:16:47, its worker running in us-west1-a at 19:18,
   **all 1,661 events written by 19:21:12** (1,658 rows). Every pane was `LATE`: the tracking
   subscription is created with the job, so it never saw the day's messages, and Dataflow's
   watermark was already past them. This is the engine-specific split ADR 0053 expected, at its
   extreme; with a fresh start and the replay inside the window, windows would close on time.
4. **Drained** at 20:00 (after the check below and the owner's OK): `JOB_STATE_DRAINED` at
   20:02:54. **The drain fired one more pane per window, empty** (pane index 1, `LATE`, 0
   events): 1,658 rows written 20:00:40-20:01:03. It changes no total, and `beam-check` now
   counts it ("empty"); the DirectRunner tests didn't show it (they never drain).
   Afterwards `gcloud dataflow jobs list --status active` was empty, no Compute Engine instance
   existed, and the topic had only its three subscriptions (the tracking one deleted).
5. **Window closed.** `terraform apply` with `beam_window = false`: 7 destroyed (the grants),
   next plan empty. The network, subscription, table, bucket and account stay; none bills by
   the hour.

### Done when: passed (2026-12-18)

- **The DirectRunner tests pass in CI:** `gcp/beam`'s 5 tests are in the CI matrix; `gcp/`'s
  71 pass (`beam-check`'s 11 included).
- **The Dataflow output equals `spend_by_minute`, minute for minute:**
  `gcp beam-check --job lhs-spend-20261218-191640 --day 2026-12-07` printed:
  `1,658 keys, 1,661 events (0 on time + 1,661 late, 3,316 late panes, 1,658 empty)`;
  landing, every key: `1,658 keys equal`; Spark's table: `1,628 closed windows equal`, 8 keys
  still open in Spark (its watermark 23:49:17 on the 7th), 0 mixing landing days; `OK`. The
  same before and after the drain.
- **Drained, nothing left running:** above (step 4).
- **Cost measured:** `docs/cost.md` 3c, about **$0.075** for the two jobs.
- **`gcp check` for 2026-12-07:** BigQuery ok (landing 1,661, BigQuery 1,661), Snowflake ok
  (1,661).
- **The freshness function stays fresh:** its 18:17 and 19:17 runs checked 2026-12-07 with the
  other three days, `fresh` (the 17:17 run had it settling).

## Sources

Read 2026-12-16. Google Cloud (pages under `docs.cloud.google.com` unless noted):

- [G1] Pub/Sub, schemas overview: `/pubsub/docs/schemas`
- [G2] Pub/Sub, create a schema: `/pubsub/docs/create-schemas`
- [G3] Pub/Sub, commit a schema revision: `/pubsub/docs/commit-schema-revision`
- [G4] Pub/Sub, BigQuery subscriptions: `/pubsub/docs/bigquery` and
  `/pubsub/docs/create-bigquery-subscription`
- [G5] Pub/Sub, Cloud Storage subscriptions: `/pubsub/docs/cloudstorage` and
  `/pubsub/docs/create-cloudstorage-subscription`
- [G6] Pub/Sub, publish to a topic with a schema: `/pubsub/docs/publish-topics-schema`
- [G7] Pub/Sub, associate a schema with a topic: `/pubsub/docs/associate-schema-topic`;
  dead-letter topics: `/pubsub/docs/dead-letter-topics`, `/pubsub/docs/handling-failures`
- [G8] Cloud Billing, budgets: `/billing/docs/how-to/budgets`
- [G9] Resource Manager, restricting service accounts:
  `/resource-manager/docs/organization-policy/restricting-service-accounts`
- [G10] Resource Manager, creating and managing policies:
  `/resource-manager/docs/organization-policy/creating-managing-policies`, and the overview,
  `/resource-manager/docs/organization-policy/overview`
- [G11] IAM, Organization Policy roles and permissions: `/iam/docs/roles-permissions/orgpolicy`
- [G12] Resource Manager, creating and managing organizations:
  `/resource-manager/docs/creating-managing-organization`
- [G13] Pub/Sub pricing: `https://cloud.google.com/pubsub/pricing`
- [G14] Cloud Storage pricing: `https://cloud.google.com/storage/pricing`
- [G15] BigQuery pricing: `https://cloud.google.com/bigquery/pricing`
- [G16] Cloud Run pricing: `https://cloud.google.com/run/pricing`
- [G18] Pub/Sub troubleshooting for Cloud Storage and BigQuery subscriptions (error states keep
  messages in the backlog and dead-letter none): `/pubsub/docs/cloudstorage-troubleshooting`,
  `/pubsub/docs/bigquery-troubleshooting`; monitoring Pub/Sub (the regional metrics, dead-letter
  monitoring): `/pubsub/docs/monitoring`; metrics list (sampling and delays):
  `/monitoring/api/metrics_gcp_p_z`; alerting behaviour (missing data, auto-close, the 5.5-minute
  evaluation delay): `/monitoring/alerts/concepts-indepth`. Read 2026-12-16 (slice 3).
- [G19] Google Cloud Observability pricing: `https://cloud.google.com/stackdriver/pricing`
  (alerting charged "no sooner than September 1, 2027"). Read 2026-12-16 (slice 3).
- [G17] Organization Policy, restricting identities by domain (legacy and managed constraints):
  `/organization-policy/restrict-domains`, `/organization-policy/domain-restricted-sharing`

Snowflake (pages under `docs.snowflake.com/en` unless noted):

- [S1] Automating Snowpipe for Google Cloud Storage: `/user-guide/data-load-snowpipe-auto-gcs`
- [S2] Snowpipe introduction: `/user-guide/data-load-snowpipe-intro`
- [S3] Snowpipe REST API overview: `/user-guide/data-load-snowpipe-rest-overview` (and
  `/user-guide/data-load-snowpipe-rest-gs`)
- [S4] Snowpipe costs: `/user-guide/data-load-snowpipe-billing`, and the release note
  `/release-notes/2025/other/2025-12-08-snowpipe-simplified-pricing`
- [S5] Workload identity federation: `/user-guide/workload-identity-federation`
- [S6] Snowflake Service Consumption Table, effective 2026-12-16:
  `https://www.snowflake.com/legal-files/CreditConsumptionTable.pdf`; data transfer costs:
  `/user-guide/cost-understanding-data-transfer`
- [S7] Configuring an integration for Google Cloud Storage: `/user-guide/data-load-gcs-config`
- [S8] Managing Snowpipe: `/user-guide/data-load-snowpipe-manage` ("Reload a file that Snowpipe
  already processed", "Files staged more than 7 days ago"); troubleshooting Snowpipe:
  `/user-guide/data-load-snowpipe-ts` ("Load missed files after you fix a problem");
  `COPY_HISTORY`: `/sql-reference/functions/copy_history`. Read 2026-12-16.
- [S9] Load metadata (64 days for COPY): `/user-guide/data-load-considerations-load`. Read
  2026-12-16.

AWS (read 2026-12-16, no update date shown):

- [A1] IAM and AWS STS condition context keys, "Available keys for AWS web identity
  federation" (Google `aud`, `oaud`, `sub`):
  `https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_iam-condition-keys.html`
- [A2] AWS Security Blog, "Access AWS using a Google Cloud Platform native workload identity":
  `https://aws.amazon.com/blogs/security/access-aws-using-a-google-cloud-platform-native-workload-identity/`

Snowflake, slice 4 (read 2026-12-16):

- [S10] Workload identity federation: `/user-guide/workload-identity-federation` ("Authenticate
  using Google Cloud service accounts and a Snowflake Python driver", limitations)
- [S11] CREATE USER (`WORKLOAD_IDENTITY`, `TYPE = GCP`, SUBJECT): `/sql-reference/sql/create-user`
- [S12] Python connector, connecting (`authenticator`, `workload_identity_provider`):
  `/developer-guide/python-connector/python-connector-connect`
- [S13] Adaptive warehouses: `/user-guide/warehouses-adaptive` (generally available; billed per
  query; Enterprise); CREATE WAREHOUSE (`WAREHOUSE_TYPE`, default `STANDARD`):
  `/sql-reference/sql/create-warehouse`; `QUERY_METERING_HISTORY`:
  `/sql-reference/account-usage/query_metering_history`; persisted query results:
  `/user-guide/querying-persisted-results`

Slice 5 (read 2026-12-17, no update date shown). Google Cloud, under `docs.cloud.google.com`:

- [G20] Dataflow security and permissions (worker service account, service agents, launcher):
  `/dataflow/docs/concepts/security-and-permissions`
- [G21] Streaming with Pub/Sub (event timestamps, the tracking subscription and its permissions,
  acknowledgement): `/dataflow/docs/concepts/streaming-with-cloud-pubsub`
- [G22] Streaming Engine: `/dataflow/docs/streaming-engine`
- [G23] Configure worker VMs (disk sizes, shared-core types): `/dataflow/docs/guides/configure-worker-vm`;
  pipeline options: `/dataflow/docs/reference/pipeline-options`
- [G24] Dataflow pricing: `https://cloud.google.com/dataflow/pricing`
- [G25] SDK version support status: `/dataflow/docs/support/sdk-version-support-status`
- [G26] Stopping a pipeline (drain): `/dataflow/docs/guides/stopping-a-pipeline`
- [G27] Streaming modes (exactly-once is the default): `/dataflow/docs/guides/streaming-modes`

Apache Beam, under `beam.apache.org`:

- [B1] Downloads (2.78.0, 2026-11-17): `/get-started/downloads/`; PyPI `apache-beam` 2.78.0
  (requires-python >= 3.11, wheels cp311-cp314; `pyarrow<26`, `protobuf<7`)
- [B2] `ReadFromPubSub` (`timestamp_attribute`: ms since the epoch or RFC 3339):
  `/releases/pydoc/current/apache_beam.io.gcp.pubsub.html`; `WriteToBigQuery`:
  `/releases/pydoc/current/apache_beam.io.gcp.bigquery.html`
- [B3] Windowing and triggers: `/documentation/programming-guide/`;
  `/releases/pydoc/current/apache_beam.transforms.window.html` (FixedWindows aligned to the
  epoch), `/releases/pydoc/current/apache_beam.transforms.trigger.html`; TestStream:
  `/releases/pydoc/current/apache_beam.testing.test_stream.html`
- [B5] Python pipeline dependencies (version match, `--extra_package`):
  `/documentation/sdks/python-pipeline-dependencies/`

In this repo: `stream.py` (`Sink`), `contracts/kafka/`, ADRs 0009, 0012, 0014, 0029-0036, 0041,
0047, and the streaming design's volumes.
