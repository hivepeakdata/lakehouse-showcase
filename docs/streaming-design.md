# Streaming design (card authorizations through Kafka and Spark Structured Streaming)

Status: decided (2026-12-02): D1 by the owner (AWS, in demo windows); the owner accepted every
recommendation in D2-D9 the same day. Recorded in ADRs 0029-0033 (and 0034, from slice 3).
Slices 1 (the AWS gate) and 2 (the producer, local) and 3 (the streaming job, local and one AWS
window) passed on 2026-12-03, and slice 4 (the showcase: `lhs_stream_window`, the runbook, the
measured cost) on 2026-12-05 (see their as-built sections). Phase 2 is complete. Phase 3's
slice 4 (2026-12-08) moved the stream to Avro on `lhs.transactions.v2` under the Glue Schema
Registry (ADR 0041, superseding 0030's message format); this document describes v1, JSON.
Depends on: [simulator design](simulator-design.md) (ADR 0001: the same event source drives
streaming), [bronze design](bronze-design.md) (ADRs 0013-0014: engine-neutral PySpark on Glue
6.0, bronze is raw), [Airflow design](airflow-design.md) (ADR 0022: steps run as ECS tasks and
Glue jobs under their own roles), ADR 0009 (no IAM users or access keys), ADR 0012 (disposable
infrastructure), ADR 0018 (each Iceberg layer is maintained by the engine that writes it)

## Purpose

Phase 2 adds a second way into the lakehouse: card transactions arrive as events on Kafka, and a
Spark Structured Streaming job writes them to Iceberg as they come, next to the daily batch path
that phase 1 built. What the phase has to show, in an interview or a post:

- a producer publishes transaction events (authorizations, then clears and cancels) to Kafka in
  event-time order, with keys that keep each transaction's events in order;
- a streaming job reads them and commits them to an Iceberg table in the Glue catalog, exactly
  once across restarts (checkpoints plus Iceberg's atomic commits), visible to Athena and
  MotherDuck within a minute;
- one stateful aggregate with an event-time watermark, so late and out-of-order events have a
  stated, tested outcome;
- **the stream and the batch agree**: for every landing day replayed, the streamed rows equal what
  bronze loaded from landing, proven by a check, not asserted (the same idea as MotherDuck's
  cross-engine check);
- no secrets anywhere: Kafka authentication is IAM (ADR 0009);
- what an hour of streaming costs, measured, and why it runs in windows rather than all the time.

It does not replace the batch path, feed silver or gold from the stream, add a schema registry
or data contracts (phase 3), or expose anything publicly.

## What exists today

- **Events.** The simulator writes each day's `transactions` as parquet under
  `landing/expense_product/transactions/dt=D/`: an insert per authorization (status `pending`),
  then an update when it clears or cancels 1-3 days later (spec `lifecycle`). Landing carries the
  corruptions: duplicates, late rows (up to 5 days), null `merchant_id`, raw descriptors and, from
  2024-07-01, `merchant_name` renamed to `merchant_descriptor` (ADR 0008).
- **Volume (scale 0.1, current days):** a few hundred to a thousand transaction rows per landing
  day. Small for Kafka, which is the point: the showcase is about correctness and operations, not
  throughput. A replay speeds time up (D4).
- **Bronze** has `lhs_bronze.transactions`, partitioned by `_landing_date`, replaced per day by a
  Glue 6.0 job (ADR 0014). `bronze check` compares bronze with landing per table and day.
- **Network.** `terraform/lakehouse/network.tf`: one VPC, two public subnets, an internet gateway
  and an S3 gateway endpoint; no NAT, no private subnets. ECS tasks get a public IP for egress.
  Glue jobs today run without a VPC connection.
- **Image and roles.** One ECS task image (`Dockerfile`, ADR 0022), one role per step, Airflow
  with no data access.
- **Budget:** `lhs-monthly-cost`, $25 a month, alerts at 50% and 100% actual and 100% forecast.

## Proposed architecture

```
 landing/transactions/dt=D/  (parquet, as the batch path sees it)
            │  read by
            ▼
 ECS task: sim stream --day D --speed N        role lhs-stream-producer
            │  IAM-authenticated Kafka producer, key = transaction id
            ▼
 MSK Serverless: topic lhs.transactions.v1 (6 partitions)    ← only during a window
            │
            ▼
 Glue 6.0 streaming job (plain PySpark, ADR 0013)   role lhs-stream-glue
            │  foreachBatch → Iceberg append, checkpoint in S3
            ├──► lhs_stream.transaction_events       raw events + Kafka lineage
            └──► lhs_stream.spend_by_minute          watermarked aggregate
            │
            ▼
 stream check D: transaction_events (D) == lhs_bronze.transactions (_landing_date = D)
```

## Decisions

### D1. Where it runs: AWS, in demo windows

**Decided (owner, 2026-12-02).** MSK Serverless and a Glue 6.0 streaming job, brought up for a
window of a few hours and torn down afterwards (ADR 0012).

Always on, the two cost roughly $1,000 a month (MSK Serverless about $0.75 a cluster-hour,
a 2-DPU Glue 6.0 streaming job about $0.62 an hour; both checked in slice 1), forty times the
budget. A window costs about $1.50 an hour (D9). Nearly all of that is uptime: the cluster
and the job bill by the hour whether events arrive or not, and this data (under 1 MB a day at
scale 0.1) adds well under a cent a month in throughput and storage.

**Why stream at all (owner, 2026-12-02).** For this product's needs, frequent batch would do:
the same Spark code on an `availableNow` trigger every few minutes, billed for minutes, is what
most teams the owner has worked with run, and it is the honest answer to "would you stream
this in production?". The phase streams anyway because the project exists to show the
technology: Kafka, consumer offsets, checkpoints, watermarks and exactly-once delivery to
Iceberg. The windows keep that affordable.

**Alternatives considered:** local Docker Kafka and Spark first (free to iterate, but the AWS
story arrives last), and one self-managed broker on Fargate (cents an hour, but you run Kafka
yourself and it isn't production-shaped). Local Kafka still has a place in tests (D8).

### D2. How the window is switched on and off

**Decided (owner, 2026-12-02).**

**A `streaming_enabled` variable in `terraform/lakehouse` (default `false`),
with every streaming resource behind `count`/`for_each` on it.** A window is one apply with
`streaming_enabled = true` and one with `false`, each with the owner's OK as usual. Always
present (they cost nothing idle): the `lhs_stream` Glue database, the two roles, the Glue job
definition, the checkpoint prefix.

- **Alternative: a separate `terraform/streaming` root** reading `lakehouse` outputs. Cleaner
  blast radius, but a second state, a second backend and cross-root references for a handful of
  resources; CLAUDE.md asks for no modules until a pattern repeats, and the same spirit argues
  against a new root.
- **Alternative: leave MSK up and only start and stop the job.** MSK Serverless bills per
  cluster-hour while it exists, so the cluster has to go.

The Iceberg tables survive a window (the data is the result); the checkpoint is deleted with the
topic, because a checkpoint's offsets mean nothing against a new cluster (D6).

### D3. What a Kafka message looks like

**Decided (owner, 2026-12-02).**

One message per landing row of `transactions` (an insert or an update),
JSON, on topic `lhs.transactions.v1`:

- **key:** the transaction `id`, so every event of a transaction lands on one partition, in order;
- **value:** the landing row's columns as they are in the parquet (both `merchant_name` and
  `merchant_descriptor` where present), plus `_landing_date` and `_event_seq` (the row's position
  in the day's replay, for the check and for debugging ordering);
- **timestamp:** the row's `updated_at` (event time), not the publish time;
- **6 partitions:** more than the volume needs, enough to show parallelism and per-partition
  ordering. Partition-hours are cheap (D9).

The streaming job parses with a schema built from `platforms.yml` (never hand-copied, as in
bronze D5), and a message that doesn't parse is kept, not dropped: it goes to
`transaction_events` with `_parse_error` set and the raw value in `_raw`.

- **Alternative: Avro with the Glue Schema Registry.** The production-grade answer, and the
  natural start of phase 3's data contracts. Deferred there: it adds a registry, a serializer
  library on both sides and compatibility rules, none of which this phase needs to prove its
  points.
- **Why the landing rows, corruptions included, and not clean truth:** the check (D7) can then
  demand equality with bronze, row for row. Duplicates and late rows are real stream behaviour
  too.

### D4. The producer

**Decided (owner, 2026-12-02).**

**A `sim stream` command in the simulator package**, run as an ECS task from the
existing image (`scripts/stream_produce.sh`, like `sim_run.sh`). It reads one or more landing
days from S3, orders each day's rows by `updated_at` (ties by `id`), and publishes them with the
gaps between events divided by `--speed` (default 1440: a day in a minute; `--speed 0` publishes
as fast as it can). It uses the IAM SASL signer (`aws-msk-iam-sasl-signer-python`) with
idempotent production and `acks=all`.

- **Why the simulator:** ADR 0001 and the simulator design reserve this ("the transaction
  generator should expose events"); the simulator already knows the spec's types.
- **Why read landing and not generate:** generation is deterministic but stateful (saved state,
  ADR 0007); replaying what landed keeps the producer simple and makes the check exact.
- **Out-of-order delivery:** a `--shuffle-seconds S` option delays a seeded share of events by up
  to S event-time seconds, so the watermark (D5) has late events to handle. Seeded, so a replay is
  reproducible.

### D5. The streaming job

**Decided (owner, 2026-12-02).**

**A new package `lhs_stream` in the `spark/` project, with its own Glue entry
point `spark/glue/stream_entry.py`**, reusing the bronze project's pinned versions (pyspark 4.1,
Iceberg 1.11), jar cache and test set-up. The job code takes a `SparkSession` and a streaming
source DataFrame; only the entry point knows about Glue and Kafka options (ADR 0013).

- **Source:** Spark's own Kafka source (`spark-sql-kafka`, Scala 2.13 build for Spark 4.1) with
  the MSK IAM auth jar, `startingOffsets=earliest`, not Glue's `GlueContext` Kafka connector.
  Keeps the code engine-neutral, as bronze is.
- **Sink:** `foreachBatch`, each micro-batch an Iceberg append to `transaction_events`, plus a
  `MERGE` of closed windows into `spend_by_minute`. Trigger every 30 seconds.
- **`transaction_events`:** the parsed columns plus Kafka lineage (`_topic`, `_kafka_partition`,
  `_offset`, `_kafka_ts`), `_ingested_at`, `_micro_batch_id`, `_run_id`. Partitioned by
  `_landing_date`. Raw like bronze: no dedup, no renames (ADR 0014's rule, applied to a second
  bronze). *Amended in slice 3:* first written `_partition` and `_batch_id`, but landing rows
  already have a `_batch_id` (the simulator's daily batch, a spec metadata column, which the raw
  table must keep), and Iceberg reserves `_partition` for a metadata column and refuses DELETE,
  UPDATE and MERGE on a table with a column of that name.
- **`spend_by_minute`:** per account and one-minute event-time window, the count and amount of
  authorizations, split by status, with a 10-minute watermark on `updated_at`. An event older
  than the watermark is not lost (it is in `transaction_events`); it just doesn't update a closed
  window, and a counter in the check reports how many did so. This is the part that shows
  watermarks, state and late data.
- **Exactly once:** the checkpoint holds offsets and state; Iceberg commits are atomic, and each
  `foreachBatch` write is idempotent on the batch id (a replayed batch after a crash is detected
  through the snapshot summary and skipped). Slice 3 kills the job mid-window to prove it.
- **Alternatives considered:** Glue's DynamicFrame Kafka connector (ties the code to Glue, against
  ADR 0013); Glue 6.0's real-time mode (for stateless, sub-second work; this job is stateful and
  doesn't need sub-second latency); EMR Serverless (one more service and role for no gain at this
  size); Amazon Data Firehose to Iceberg (no Spark, so it doesn't show what the phase is about).

### D6. Network, roles and checkpoints

- **MSK Serverless lives in the existing VPC's two subnets** with its own security group allowing
  9098 (IAM) from the producer's and the Glue job's security groups only.
- **The Glue job needs a NETWORK connection into the VPC.** Glue's interfaces get no public IP, so
  in public subnets without a NAT they reach nothing beyond the VPC. **Decided (owner, 2026-12-02):
  interface endpoints for `glue`, `sts`, `logs` and `monitoring`, created only with the window**
  (about $0.01 an hour each per AZ), plus the existing S3 gateway endpoint. A NAT gateway (about
  $0.045 an hour plus data) would also work; endpoints are cheaper and keep traffic private. Slice 1
  finds out whether the list is complete.
- **Roles (least privilege, `aws_iam_policy_document`):**
  - `lhs-stream-producer` (ECS task role): `kafka-cluster:Connect`, `DescribeTopic`,
    `WriteData` on the one topic, `CreateTopic` on it only; read on
    `landing/expense_product/transactions/`.
  - `lhs-stream-glue` (Glue job role): `kafka-cluster:Connect`, `DescribeTopic`, `ReadData`,
    `DescribeGroup`/`AlterGroup` on its group; read and write on
    `warehouse/lhs_stream/` and `ops/streaming/checkpoints/`; Glue catalog on `lhs_stream`
    only; read on `lhs_bronze.transactions` for the check.
  - Truth is never readable by either (ADR 0017).
- **Checkpoints** in `s3://lhs-<acct>-ops/streaming/checkpoints/<query>/`, deleted at the end of
  a window together with the cluster. A new window starts from the earliest offset of a new topic
  and appends; the check and the idempotent writes make a replayed day harmless.

### D7. The stream-vs-batch check

**Decided (owner, 2026-12-02).**

**`stream check --day D`** (in `lhs_stream`, run locally with
the read-only profile or as a Glue job run), which for each replayed landing day compares
`lhs_stream.transaction_events` with `lhs_bronze.transactions` where `_landing_date = D`:

- row counts equal, after removing replays of the same Kafka offset (a window that re-reads a
  day);
- an order-independent checksum of the data columns equal (lineage columns left out, as in
  bronze's comparisons);
- no `_parse_error` rows;
- `spend_by_minute` totals equal the events' totals, minus the late events it reports.

Any difference fails the check. It is the phase's headline proof, like the cross-engine check in
the MotherDuck phase.

### D8. Tests

- **Producer:** pytest in `simulator/tests` with a fake producer object (ordering, keys,
  timestamps, speed, seeded shuffle), no network.
- **Streaming job:** pytest in `spark/tests`, local Spark and Iceberg in a temp directory, the
  source a `MemoryStream` (or a file source) fed with messages built from a scale-0.01 landing
  day: parsing, parse errors, the watermark and late events, idempotent replays of a batch, the
  check. No Kafka, no network.
- **Optional local integration run:** a `docker compose` Kafka (KRaft, one broker) for an
  end-to-end run on a laptop, not part of `pytest`.

### D9. Cost

Unverified figures for `us-west-2`, to be checked against the pricing pages in slice 1 and
measured from the bill afterwards.

| Item | Basis | Per window-hour |
|---|---|---|
| MSK Serverless cluster | about $0.75 per cluster-hour | $0.75 |
| MSK partitions | 6 × about $0.0015 per partition-hour | about $0.01 |
| MSK throughput and storage | a few MB per window, about $0.10/GB in, $0.05/GB out | under $0.01 |
| Glue 6.0 streaming job | 2 DPU (the minimum) × about $0.31 per DPU-hour | about $0.62 |
| Interface endpoints | 4 endpoints × 2 AZs × about $0.01 | about $0.08 |
| Producer task | Fargate, 0.25 vCPU, minutes per window | about $0.01 |
| **Total** | | **about $1.50** |

A 4-hour demo window is about $6; two a month fit the $25 budget beside the daily batch runs. Two
guards: a 6-hour timeout on the Glue job ends a forgotten job, and a CloudWatch alarm on the MSK
cluster's existence past 8 hours emails the owner. *(Amended 2026-12-07: the alarm was never
built, ADR 0029. Only the timeout exists; it ends the job, not the cluster or the endpoints, so
a forgotten window is otherwise caught only by the `lhs-monthly-cost` budget's alerts.)* What
the owner can quote, once measured: "an hour
of streaming costs about $1.50; left on, it would cost forty times our monthly budget, so it runs
when someone watches."

## Terraform

All in `terraform/lakehouse`, new file `streaming.tf`. Behind `streaming_enabled`: the MSK
Serverless cluster and its security group, the Glue NETWORK connection and its security group,
the interface endpoints, the MSK alarm (never built: ADR 0029's amendment). Always present: the `lhs_stream` Glue database, the roles
and policies, the Glue streaming job definition (Glue 6.0, `gluestreaming`, 2 × G.1X), the ECS
task definition for the producer. The Iceberg tables are created by the job on first write, not
by Terraform (as in bronze).

## Build slices

1. **Gate (AWS).** `streaming_enabled = true`; a minimal producer task sends 1,000 JSON messages;
   a minimal Glue 6.0 streaming job reads them with IAM auth and appends them to an Iceberg table.
   Done when: Athena counts 1,000 rows; the network, the endpoint list, the jars and the IAM
   actions are recorded; cluster creation time and the hourly prices are checked; the window is
   torn down and the bill shows the cost. This slice exists because D5 and D6 rest on assumptions
   (Spark's Kafka source and the IAM jar on Glue 6.0, Glue without a NAT) that only AWS can test.
2. **Producer (local).** `sim stream` with its tests (D4, D8). Done when: tests pass and a local
   Kafka run delivers a scale-0.01 day in event-time order.
3. **Streaming job (local, then AWS).** `lhs_stream` with both tables, the watermark, idempotent
   batches and `stream check` (D5, D7), tested locally; then one AWS window replays 7 landing
   days. Done when: `stream check` passes for all 7 days, including after the job is killed and
   restarted mid-window, and Athena and MotherDuck both read `transaction_events`.
4. **Showcase.** An optional Airflow workflow `lhs_stream_window` (start job, run the producer for
   a range of days, wait, stop job, run the check), screenshots (the Glue streaming metrics, a
   query seeing rows arrive), measured cost per hour, the write-up, and a runbook in
   `docs/runbooks/streaming.md` for opening and closing a window.
   Two constraints from slice 3: the watermark lives in `transaction_events` and is never reset
   (ADR 0034), and it stands near the end of 2026-12-02, so a window must replay only landing
   days after the last one streamed (earlier days would all count as late, and a day streamed
   twice fails `stream check`), unless both `lhs_stream` tables are dropped first; and recovery
   from an unfinished batch takes two job starts (slice 3's finding). Worth a try in the window:
   `--user-jars-first true`, to see whether Spark's own Kafka source avoids that restart failure.

   **Slice 4 plan (approved by the owner, 2026-12-03).** Landing in S3 ends at
   2026-12-02, the last streamed day; `lhs_daily` (every 4 hours, D at most yesterday) adds
   2026-12-03 after 00:00 UTC on 12-04 and 2026-12-04 after 00:00 UTC on 12-05. No new data is
   generated for the slice: the daily pipeline brings the days, already in bronze.

   *Built first (no AWS):*
   - **`--stop-when-idle SECONDS`** for the streaming job (a helper in `lhs_stream.job`, a flag in
     `stream_entry.py`): once the query has read data, it stops after that many seconds without
     new input, and the Glue run ends SUCCEEDED. Why: Airflow's `GlueJobOperator` can then wait
     for the stream like any job, and the code package still doesn't call Glue (its tasks reach
     S3 and Logs only, CLAUDE.md). Without the flag the job runs until stopped, as today. Tested
     with the file source.
   - **`lhs_stream_window`** (manual; parameters `first`, `last`, `speed`, `shuffle_seconds`):
     `resolve_stream_days` → `create_topic` (ECS) → `stream` (Glue, waits, `--stop-when-idle
     120`) beside `replay` (ECS) → `check` (Glue, `--run-mode check`) → `mark_streamed`.
     `resolve_stream_days` defaults `first` to the day after the latest `streamed/<D>` marker in
     `s3://lhs-<acct>-ops/airflow/` and `last` to the latest `done/<D>`, and refuses a range that
     starts on or before a streamed day, ends after the latest done day, or is longer than the
     stream task's 3600 s limit allows at the given speed. `mark_streamed` writes `streamed/<D>`
     only after the check passed (ADR 0023's pattern; it guards ADR 0034's never-reset
     watermark). Retries carry slice 3's quirks: `stream` retries once after 30 s (the second
     start after an unfinished batch, and `ConcurrentRunsExceededException`), `check` twice
     after 30 s (it starts seconds after the stream run stops). Opening and closing the window
     stay Terraform applies with the owner's OK; the workflow only runs inside a window.
   - **Terraform:** the workflow and its template variables; `lhs-airflow` may start, watch and
     stop `lhs-stream-transactions`, run the producer task definition, pass
     `lhs-stream-producer`, and read the producer's log group. The Glue code ships through
     Terraform's upload, so no image push.
   - **Runbook `docs/runbooks/streaming.md`:** open (edit `terraform.tfvars`, plan, apply), run
     (the workflow, or the manual steps: create-topic, start the job, replay, wait, stop, check),
     recover (the two starts, the 12 s wait), close (apply, delete the checkpoint, empty plan),
     what it cost.
   - Seeded once by hand, with the owner's OK: `streamed/2026-11-26` to `streamed/2026-12-02`
     (slice 3's days), so the resolver knows where the watermark stands.

   *The one AWS window* (about 45 minutes, about $1), on 2026-12-05 after `lhs_daily` has done
   2026-12-04: open; run `lhs_stream_window` for 2026-12-03 at `--speed 288` (a day in five
   minutes, so the screenshots catch rows arriving: Glue's streaming metrics, an Athena count
   re-run as rows land); then 2026-12-04 by the runbook's manual steps with `--user-jars-first
   true`: which Kafka jar loads (driver log), a kill mid-replay and one restart, then stop and
   check; close; delete the checkpoint.

   *Cost:* the window's bill by service from Cost Explorer (slices 1 and 3 should show for
   2026-12-03 by now), divided by the window's hours.

   *Done when:* `stream check` passes for both days (one through the workflow, one through the
   runbook); the jar result is in ADR 0031's amendment; screenshots in `docs/images/streaming/`;
   the window closed and the next `plan` empty; the cost per hour measured; the as-built section,
   the README and CLAUDE.md say phase 2 is complete.

## As built: slice 1 (2026-12-03)

One window, 14:12 to 14:29 UTC (about 17 minutes, MSK for 14 of them). Code: commit `de057e1`
(`terraform/lakehouse/streaming.tf`, `spark/glue/stream_gate.py`,
`scripts/stream_gate_produce.py`, `spark/scripts/fetch_stream_jars.sh`).

| Check | Result |
|---|---|
| Open the window (`apply`, 40 added, 1 changed, 3 replaced) | Pass, 2 min 27 s. MSK Serverless took 2 min 18 s; the four endpoints 43-63 s. The 3 replaced were the batch task definitions, repinned to the new image (it adds `confluent-kafka` and `aws-msk-iam-sasl-signer-python` to the simulator environment) |
| Producer on Fargate, IAM auth (OAUTHBEARER through AWS's signer) | Pass: created `lhs.gate.v1` (6 partitions), 1,000/1,000 delivered in 0.1 s, idempotent, `acks=all`. Run twice |
| Glue 6.0, Spark's Kafka source and the MSK IAM jar (D5) | Pass with the jars at the versions Spark 4.1.1's pom names (`spark-sql-kafka-0-10_2.13` 4.1.1, `kafka-clients` 3.9.1, `commons-pool2` 2.12.1, `aws-msk-iam-auth` 2.4.0 `all`): no classpath conflict with Glue's own libraries. *Corrected in slice 3:* Glue loads its own build of the Kafka source (`spark-sql-kafka-0-10_2.13-4.1.1-amzn-0`) ahead of ours, so the job ran on Glue's, not on the jar in `--extra-jars` |
| Glue in the VPC without a NAT (D6, ADR 0032) | Pass: `glue`, `sts`, `logs` and `monitoring` endpoints plus the S3 gateway; no timeouts, unknown hosts or access-denied errors in the job's logs. Whether all four are needed was not tested |
| Rows in Iceberg, read by Athena | Pass: `lhs_stream.gate_events` 2,000 rows, 2,000 distinct (partition, offset), all 6 partitions |
| Latency (Kafka timestamp to the micro-batch's `_ingested_at`) | 18.8 s for every event of the second run (one micro-batch, 30 s trigger) |
| Close the window (`apply`, 1 added, 6 changed, 8 destroyed) | Pass, 2 min 38 s (MSK 10 s, endpoints 2 min 12-33 s); the next `plan` showed no changes |
| Glue time | 822 DPU-seconds over two runs (0.23 DPU-hours) |

Findings for later slices:

- **The topic must exist before the job starts.** The first run started before the producer had
  created the topic and failed after Spark's offset retries (`UnknownTopicOrPartitionException`,
  89 s). The connection and IAM were fine: the error came from the broker. Slice 3 creates the
  topic first (the producer's `--create-only`, or Terraform) and the runbook orders it.
- **Big S3 objects need `source_hash`, not `etag`:** the two ~10 MB jars were uploaded in parts,
  so their ETag is not an MD5 and every plan showed a change. Fixed in `streaming.tf`.
- **`terraform.tfvars` is the switch.** The window was opened with `-var` on the command line;
  the next plain `apply` would have closed it. Windows are opened by editing the file.

Still open: a batch run (`lhs_daily`) while a window is open (its STS and Logs calls then go
through the endpoints; the endpoint group admits `lhs-ecs-tasks`); the `us-west-2` prices
against the pricing pages; the window's cost on the bill (it takes about a day to appear).

## As built: slice 2 (2026-12-03)

Local only: no AWS, no Terraform. Code: `simulator/src/expense_sim/stream.py` (wired into
`cli.py` as `sim stream`), `simulator/tests/test_stream.py`, `scripts/stream_produce.sh`, and a
local broker in `simulator/kafka/` (`docker-compose.yml`, `check_order.py`).

```bash
cd simulator
uv run sim stream --bootstrap <servers> --create-only           # the topic, nothing published
uv run sim stream --bootstrap <servers> --from 2026-10-15 --to 2026-10-21 \
    --landing s3://lhs-<acct>-landing [--speed 1440] [--shuffle-seconds 300 --shuffle-share 0.1]
scripts/stream_produce.sh create-topic                          # what the ECS task runs
scripts/stream_produce.sh replay 2026-10-15 2026-10-21 --shuffle-seconds 300
```

What it does, as ADR 0030 says: reads `landing/expense_product/transactions/dt=D/` (a local path
or `s3://`, through pyarrow's filesystem), orders each day by `updated_at` then `id`, and
publishes one JSON message per row to `lhs.transactions.v1` (6 partitions): key the `id`, value
the landing columns as they are plus `_landing_date` and `_event_seq`, timestamp `updated_at`.
`confluent-kafka` with AWS's IAM signer (OAUTHBEARER, as slice 1's gate producer), idempotent,
`acks=all`. A day without a landing folder publishes nothing and the replay goes on. The Kafka
client is behind a small `Sink` interface; the tests use a fake.

Choices made in the slice, not spelled out by the ADR:

- **JSON encoding:** timestamps as ISO 8601 UTC strings with microseconds and `Z`, decimals as
  strings (`"50.41"`), dates as `YYYY-MM-DD`, nulls as `null`. Decimals as strings because no
  JSON consumer can then read money as a float. Spark 4.1.1's `from_json` reads all three
  exactly into `timestamp`, `decimal(18,2)` and `date` (checked locally). The value is built
  vectorized (polars casts, then `write_ndjson`), not row by row.
- **Pacing clock clamped to the landing day's midnight.** About 1% of a landing day is late rows
  1-5 days old (ADR 0008). Ordered by `updated_at` they come first, and pacing on their raw gaps
  would make a day take up to six minutes at `--speed 1440`, mostly waiting. Each row's release
  time is `max(updated_at, D 00:00)`. The order is unchanged; the late rows go out at the start
  of their landing day, which is when the batch path sees them. One replay clock runs across
  all the days of a run. The pacer measures from the first release, not the last message, so
  sleep overshoot doesn't add up, and it sleeps at most 1 s at a time so the client can serve
  callbacks and IAM token refreshes.
- **The shuffle:** `--shuffle-share` (default 10%) of the rows are released up to
  `--shuffle-seconds` later. The randomness comes from `RunRng(seed).for_key("stream_shuffle",
  "transactions", day)`, keyed by day as in ADR 0002, so a day shuffles the same alone or inside
  a range. `--seed` defaults to the spec's seed. `_event_seq` is the position in the publish
  order, so a delayed event has a larger `_event_seq` than events that happened after it.
- **Partitioner `murmur2_random`** (the Java client's) instead of librdkafka's default
  `consistent_random`, so a key lands on the partition a Java or Spark producer would choose.
- **`--create-only`** creates the topic and exits (slice 1: the Glue job fails if it starts
  first). Every replay also ensures the topic exists. An existing topic is left as it is.
- **`--auth plaintext`** is for the local broker. On AWS the default is `iam`.

**Measured:**

| Check | Result |
|---|---|
| pytest `simulator/tests/test_stream.py`, fake sink, no network | 18 tests, each under 0.2 s (they share the session's cached scale-0.01 run). They cover ordering, keys, timestamps, the value columns (both sides of the 2024-07-01 rename), exact round-trips of decimals and timestamps, pacing on an injected clock, the seeded shuffle, missing days, the CLI and the topic config |
| Whole simulator suite | 238 passed |
| Local Kafka 4.1.1 (KRaft, one broker), 2026-10-15 at `--speed 0` | 228/228 delivered in 0.1 s. `check_order.py` read them back in event-time order on all 6 partitions (32-46 each): `_event_seq` increasing, key = `id`, Kafka timestamp = `updated_at`, every transaction on one partition. 227 transactions for 228 messages: a landing duplicate, kept |
| Seven days (2026-10-15 to 21) through `stream_produce.sh`, `--shuffle-seconds 300` | 1,224/1,224 delivered in 0.1 s. Every day complete. 25 events (2%) arrived behind a later event, median 65 s behind |
| 2026-10-22 at the default `--speed 1440` | 217/217 delivered in 59.7 s: a day in a minute |
| Retention (the finding below) | First run, default 7-day `retention.ms`: the broker deleted 12 of 2026-10-22's 217 messages during the run, along with the earlier days. With `retention.ms=-1`, all 1,441 messages of the eight days were still there after the broker's next retention pass. In the same pass, a control topic with the default retention lost all 228 messages of 2026-10-15 ("Deleting segment ... due to retention time") |

**Findings for slice 3:**

- **Event-time timestamps and time-based retention don't mix.** A segment is deleted once its
  newest timestamp is older than `retention.ms`, measured against the broker's clock. A replayed
  day is months or years old, so under the default 7 days the broker deletes it at its next
  retention pass (every 5 minutes on Apache Kafka), maybe before the job has read it. The
  producer creates the topic with `retention.ms=-1` (MSK Serverless allows it: "Unlimited; set
  it to -1"). The topic dies with the window's cluster, so this costs nothing. Two consequences:
  the topic must be created by `create-topic`, not by anything else with default settings; and
  keeping `updated_at` as the timestamp (ADR 0030) is what makes this necessary. The
  alternative, `message.timestamp.type=LogAppendTime`, would lose event time from the Kafka
  timestamp; the value would still carry it.
- **Terraform change (slice 3):**
  - `lhs-stream-producer` needs `s3:ListBucket` on the landing bucket (condition `s3:prefix`
    `expense_product/transactions/*`) and `s3:GetObject` on
    `expense_product/transactions/*`. The buckets use SSE-S3, so no KMS grant.
  - Creating the topic with a config needs only `kafka-cluster:CreateTopic`, which the role has
    (MSK's topic-operations table).
  - The producer task definition's command becomes `scripts/stream_produce.sh` (today it is the
    gate script with `--help`).
  - The image must be rebuilt from this commit and pushed.
- **Unverified until AWS:** reading `s3://` through pyarrow with the ECS task role. pyarrow's
  S3 filesystem uses the AWS C++ SDK's default credential chain, which includes container
  credentials. If it fails, `stream_produce.sh` can `aws s3 sync` the days to local disk first.
  The IAM path through `KafkaSink` is the same as slice 1's gate producer, which passed.
- **Lateness is global, ordering per partition.** Spark's watermark is the maximum event time
  seen across all partitions minus the delay, so the shuffled events are late against the whole
  stream. Within one partition they rarely look late (at most one per day per partition here).
  At scale 0.01 events are minutes apart, so a 300 s shuffle reorders only 2% of events. Use
  scale 0.1 days, or a larger `--shuffle-seconds`, for a convincing late-data demo.
- **Late landing rows are very late for the aggregate.** Rows 1-5 days old go out at the start
  of their landing day. That is behind any 10-minute watermark carried over from the previous
  day, so `spend_by_minute` will count them as late, and the check must expect that.
- Kafka timestamps are milliseconds. The value keeps `updated_at` to the microsecond, and
  `stream check` should compare the value, not the Kafka timestamp.

## As built: slice 3 (2026-12-03)

Code: `spark/src/lhs_stream/` (`schema.py`, `job.py`, `check.py`, `cli.py`),
`spark/glue/stream_entry.py`, `spark/tests/test_stream.py` and `stream_messages.py` (commit
`f73af19`); Terraform in `streaming.tf` (commit `cb10425`) and `engines.tf` (this commit). One
window, 17:09:57 to 17:36:38 UTC (26.7 minutes from the start of the opening apply to the end of
the closing one), image `cb1042584ab5`.

```bash
cd spark
uv run stream check --region us-west-2 --warehouse s3://lhs-<acct>-lakehouse/warehouse \
    --from 2026-11-26 --to 2026-12-02          # read-only credentials, 55 s on a laptop
# on Glue instead: start lhs-stream-transactions with --run-mode check --days FIRST:LAST
```

How the job works (ADR 0034): one query, `foreachBatch` every 30 s; each batch appends
to `transaction_events` and MERGEs into `spend_by_minute`. The watermark is the job's own
(Spark's rule, kept by hand because `withWatermark` can't serve a sink that also writes the raw
rows), stored in the snapshot summary of each append. A window's counts are read back from
`transaction_events` in the batch whose watermark closes it; later events for it are its
`late_events`. Each append records the query id and batch id and is skipped when already there;
each spend row records the micro-batch that last changed it.

**Local (part A):** 21 tests in `spark/tests/test_stream.py` (no Kafka, no network; messages
built by `sim stream`'s own encoder, a file source as Kafka), whole spark suite 58 passed.

**AWS (part B):**

| Check | Result |
|---|---|
| Terraform (`apply`, 9 added, 2 changed, 4 replaced) | Pass: Glue job `lhs-stream-transactions`; producer reads landing transactions; `lhs-stream-glue` reads `lhs_bronze.transactions`; the three batch task definitions repinned to the new image |
| Open the window (`apply`, 8 added, 2 changed, 1 replaced) | Pass, 3 min 31 s (MSK 3 min 19 s, endpoints 33-64 s) |
| Topic (`stream_produce.sh create-topic` on Fargate) | Pass: `lhs.transactions.v1` created with `retention.ms=-1`, then the job started (query up 2 min 14 s after `start-job-run`) |
| Replay (`stream_produce.sh replay 2026-11-26 2026-12-02 --shuffle-seconds 300`, speed 1440) | Pass: 14,152/14,152 delivered in 420.5 s, 0 failed; the producer read `s3://` landing through pyarrow with the task role (slice 2's open question) |
| Latency, producer's day complete to its last row in Iceberg | 16 s for 2026-11-26 and for 11-27 (30 s trigger). The Kafka timestamp is event time, so it can't measure latency |
| Kill mid-replay (`batch-stop-job-run` at 17:20:42, during day 3) | The kill landed between batch 7's two commits: its append was in, its MERGE wasn't. Run 2 skipped the append (`replayed: append skipped`) and redid only the MERGE (798 rows) |
| Restart | Two needed (finding below): run 2 failed after committing batch 7; run 3 (17:24:34) read the backlog in one batch of 6,843 events |
| Rows in Iceberg, read by Athena | Pass: 14,152 rows, 14,152 distinct (partition, offset), all 6 partitions, 0 parse errors; `spend_by_minute` 14,030 counted + 109 late = 14,139 = 14,152 − 13 still open |
| `stream check` for the 7 days | Pass for every day: rows equal bronze (2,580 / 2,622 / 1,746 / 1,375 / 1,933 / 1,894 / 2,002), checksums equal, 0 re-reads, 0 parse errors, every closed window equal to its events; 13 events of 2026-12-02 in windows still open |
| MotherDuck and local DuckDB (`lhs-motherduck`, Glue Iceberg REST) | Pass after `lhs_stream` was added to the engine read policy (`apply`, 1 changed): both read 14,152 rows, amounts 1,816,221.44 and the same spend totals as Athena; 1.0 s and 3.6 s |
| Close the window (`apply`, 1 added, 2 changed, 8 destroyed) | Pass, 2 min 30 s (MSK 1 min 57 s, endpoints 2 min 24 s); the next `plan` showed no changes |
| Glue time | 1,127 DPU-seconds over three runs (0.31 DPU-hours) |

**Cost of the window, estimated** from the measured times and D9's prices (the bill shows it in
about a day): MSK 26 min, about $0.33; endpoints 8 endpoint-AZs for 26 min, about $0.04; Glue
0.31 DPU-hours, about $0.10; producer task, under $0.01. **About $0.47 for the window**, in line
with D9's $1.50 an hour with the job running throughout.

Findings:

- **Two column names from D5 clash.** Landing already has a `_batch_id` (the simulator's daily
  batch), so the micro-batch is `_micro_batch_id`; Iceberg reserves `_partition` and refuses
  DELETE, UPDATE and MERGE on a table with such a column (slice 1's append-only gate never hit
  it), so the partition is `_kafka_partition`. D5 and ADR 0031 amended; a schema guard fails on
  either kind of clash.
- **Glue 6.0's own Kafka source fails the first batch after a restart when that batch is a
  replay.** The stack shows Glue loads `spark-sql-kafka-0-10_2.13-4.1.1-amzn-0`, its own build,
  ahead of the jar in `--extra-jars` (slice 1's "no classpath conflict" is right, but ours isn't
  the one used). `KafkaMicroBatchStream.metrics` throws a NullPointerException while building the
  progress report, because the run replayed a batch from the offset log without fetching the
  latest offsets. It happens after the batch's sink writes and its commit-log entry, so a second
  restart starts a new batch and runs normally. Exactly once holds (the batch-id guards make a
  repeated replay harmless), but recovery from an unfinished batch takes two restarts. The
  slice 4 runbook must say so, and an Airflow window workflow can retry the start once.
- **Restarting right after a stop:** `start-job-run` within seconds of the run reaching STOPPED
  fails with `ConcurrentRunsExceededException`; a retry 12 s later worked.
- **Spark 4.1 can't plan a MERGE whose source still reads an Iceberg table** (`No plan for
  TableReference`): the spend source is cut with `localCheckpoint()` first.
- **Long-lived sessions cache Iceberg metadata,** and the streaming query commits through its
  own cloned session: `stream check` refreshes the tables before reading.
- **PySpark reads a naive `datetime` literal in the Python process's local zone,** which shifted
  the check's day by the laptop's offset: the check compares UTC dates and refuses a non-UTC
  session.
- **Spark's Iceberg catalog writes `warehouse/<db>.db/`, dbt writes `warehouse/<db>/`:** the
  engine read policy maps each database to its own prefix.
- **A day replayed in two different windows is not harmless, against D2.** A new cluster starts
  offsets at 0 again, so the check's "remove re-reads of the same partition and offset" doesn't
  match one day's messages across two windows, and the check fails on the extra rows (correctly
  reporting them). Within a window, including restarts, it is exact. Replay each day once, or
  key re-reads on (`_landing_date`, `_event_seq`) if re-replays are wanted.
- **The image push** took 25 minutes uploading layers; a first attempt hung for 39 minutes in
  the local builder (OrbStack) before running a step and was stopped.

After the window, with the owner's OK, both checkpoints (`lhs_stream/`, 24 objects, and slice 1's
`gate/`, 10) were deleted from `s3://lhs-<acct>-ops/streaming/checkpoints/` (D2: their offsets
mean nothing against a new cluster). Still open: maintenance for `lhs_stream` (ADR 0018), which
must keep the newest stream snapshot (ADR 0034); the window's cost on the bill. ADR 0034 was
accepted by the owner the same day.

## As built: slice 4 (2026-12-05)

Code: `--stop-when-idle` (`spark/src/lhs_stream/job.py` `run_until_idle`, commit `a67e2dd`), the
workflow `airflow/workflows/lhs_stream_window.yaml.tftpl` with `resolve_stream_days` and
`mark_streamed` in `airflow/src/lhs_airflow/tasks.py` and its Terraform (`135b9c6`), the runbook
[docs/runbooks/streaming.md](runbooks/streaming.md) (`73a2cb9`), and three fixes found in the
window (`199e2e8`, `417c463`, `adb1240`). One window, 17:57:37 to 19:31:44 UTC (94 minutes from
the start of the opening apply to the end of the closing one; about 40 of them waiting on the
owner's OK for the two fix applies and the close), image `cb1042584ab5` (unchanged: the job's
code ships through Terraform's upload). The days were swapped against the plan: 2026-12-03 by
the runbook's manual steps, while the workflow's first fix waited for its apply, and 2026-12-04
through the workflow.

| Check | Result |
|---|---|
| Terraform (`apply`, 3 added, 7 changed, 1 destroyed, 2026-12-03) | Pass: the workflow, `lhs-airflow` may run the producer and the streaming job; the next `plan` empty. Seeded `streamed/2026-11-26` to `12-02` by hand |
| Open the window (`apply`, 8 added, 2 changed, 1 replaced) | Pass, 63 s: MSK Serverless 56 s this time (slice 3: 3 min 19 s), endpoints 33-43 s |
| 2026-12-03 by hand, speed 288, with `--user-jars-first true` | Topic created on Fargate (80 s); 2,232/2,232 delivered in 300.5 s; batches 0-7 in Iceberg |
| `--user-jars-first true` (the slice 3 question) | **No help.** With it the stack names Spark's own `spark-sql-kafka-0-10_2.13-4.1.1.jar`, not Glue's `-amzn-0` build, and the first restart after an unfinished batch still fails the same way (`NullPointerException`, `Option.get()` null, in `KafkaMicroBatchStream.metrics`) after replaying the batch (511 events). The bug is Spark 4.1.1's, not Glue's. ADR 0031 amended |
| Leaving a batch unfinished | The first kill (`batch-stop-job-run` 22 s after a batch line) landed after batch 5's commit; the job also ran batch 6 while STOPPING. What worked: start, poll the checkpoint for `offsets/<next>`, stop the moment it appears (batch 7: offsets written, no commit) |
| Second start, `--stop-when-idle 120` | The failed run had committed the whole backlog, so this one read nothing: it waited out the 10-minute first-event grace, logged `0 events, idle 600 s: stopping`, and ended SUCCEEDED (633 s). The grace was added for exactly this case |
| `stream check` 2026-12-03 (Glue, `--run-mode check`) | Pass: bronze 2,232 = stream 2,232 (+0 replayed), checksums equal, 0 parse errors; 2,186 events in 2,180 closed windows, 28 still open. 85 s |
| `lhs_stream_window` runs 1-4 | Failed on MWAA Serverless's template handling, below; no data moved (run 4 failed in `resolve_stream_days`) |
| `lhs_stream_window` run 5, 2026-12-04, speed 288 | **Pass, end to end in 18 min** (start 18:52:12, end 19:10:19; 2 min queued): `resolve_stream_days` picked 2026-12-04 itself (10 s), `create_topic` 79 s, `replay` 2,185/2,185 in 300.4 s (task 384 s), `stream` batches 8-19 then `2185 events, idle 120 s: stopping` (Glue SUCCEEDED, 517 s), `check` 114 s, `mark_streamed` wrote `streamed/2026-12-04` |
| `stream check` 2026-12-04 | Pass: bronze 2,185 = stream 2,185 (+0 replayed), checksums equal, 0 parse errors; 2,155 events in 2,149 closed windows, 12 still open |
| A query seeing rows arrive | Athena every ~15 s during run 5: 73 rows at 18:57:21, then a step every 30 s (each micro-batch) to 2,185 at 19:02:16: ![rows arriving](images/streaming/rows-arriving-2026-12-04.png) |
| Close the window (`apply`, 2 added, 3 changed, 9 destroyed) | Pass, 2 min 27 s (MSK 8 s, endpoints 2 min 22 s); includes the last workflow fix; the next `plan` showed no changes |
| Glue time | 3,415 DPU-seconds over 8 runs (0.95 DPU-hours): 2 checks 348, the workflow's stream 1,035, the rest the manual day and its restarts |

**What MWAA Serverless does with a workflow's templates** (four runs, four failures, none
before a task: worth knowing for any Serverless workflow with parameters):

1. It renders the whole template when a run starts, with the override parameters **alone**: the
   YAML's `params:` defaults aren't merged in (`'dict object' has no attribute 'shuffle_seconds'`).
2. That rendering has no `run_id` (`'run_id' is undefined`).
3. Its sandbox is stricter than Jinja's own, which allows `dict.get`:
   `access to attribute 'get' of 'dict' object is unsafe`. `ti.xcom_pull` passes.
4. At task time, a declared parameter that the run didn't override arrives as its schema,
   `{'type': 'string', 'value': ''}`, not its value. Overridden ones arrive as values, which is
   why `lhs_backfill` (whose runs always pass both parameters) never met any of this.

Run 5 passed all four parameters. The workflow now declares none and reads each through Jinja's
`default` filter, so a missing one is undefined at both moments; `airflow/tests` renders every
field of every workflow the way Serverless does (sandboxed without dict and list methods, strict
undefined, overrides only, no `run_id`), and fails on forms 1-3. That version is deployed, and
passed in AWS in the follow-up window below (2026-12-07), started with `speed` alone.

**Cost.** The bill has caught up with slices 1 and 3 (2026-12-03, Cost Explorer): MSK Serverless
0.589 cluster-hours for $0.442, so $0.75 an hour, and 12 partition-hours for $0.018; Glue
$0.31 a DPU-hour (Gen2). D9's prices hold. Slice 4's window, estimated from its measured times
and those prices, then as billed for 2026-12-05 (Cost Explorer, 2026-12-07):

| Item | Basis | Estimated | Billed |
|---|---|---|---|
| MSK Serverless cluster | 91 min (17:58:30 to 19:29:25) at $0.75; billed 1.513 h | $1.14 | $1.135 |
| MSK partitions | 6 × 1.5 h at $0.0015; billed 10 partition-hours | $0.01 | $0.015 |
| Glue | 0.95 DPU-hours at $0.31; billed 1.018 for the day, less the daily bronze run (about 0.056) | $0.29 | $0.296 |
| Interface endpoints | 8 endpoint-AZs × 1.55 h at $0.01; billed 16 endpoint-hours | $0.12 | $0.160 |
| Producer tasks, workflow runs | 4 Fargate tasks of minutes; 5 short runs (MWAA above its usual day) | about $0.02 | about $0.04 |
| **Window** | 94 minutes | **about $1.58** | **about $1.65** |

The estimate held to 5%. The difference is the endpoints: they bill each started hour, so a
94-minute window pays two hours on all eight endpoint-AZs. A window under an hour pays one.

**Measured cost per hour: about $1.46 with the job running** (MSK $0.75, Glue 2 DPU $0.62,
endpoints $0.08, partitions $0.01), or $1.00 an hour averaged over this window, in which the job
ran 29 of 94 minutes. Uptime is all of it: the two days' 4,417 events added nothing measurable.
A workflow window for one day at speed 1440 costs about 25 minutes, about $0.60: open 1 min, the
run about 12 (queue 2, topic 1.5, job start 2, replay 1, drain 2, check 2, markers), close 2.5,
and the time between.

Findings:

- **The window's real cost is waiting.** About 40 of its 94 minutes passed between a finding and
  the owner's OK for the next apply, at $1 an hour. Fix the workflow before the window, not in
  it: the render test above now catches the class of error that cost this one three applies.
- **`--user-jars-first` changes the jar, not the outcome** (ADR 0031): the restart failure
  is Spark 4.1.1's own; the two-starts recovery stays, in the runbook and in `stream`'s two
  retries.
- **`--stop-when-idle` works on Glue**, in both of its cases: drained (120 s after the last
  event) and nothing to read (the 600 s grace). The workflow could wait on the job like any job.
- **Killing a stream mid-batch on purpose** takes watching the checkpoint, not the logs: a
  batch's log line comes after its commit, and the run keeps going for a batch or so while
  STOPPING.
- **MSK Serverless creation time varies:** 56 s here, 2 min 18 s in slice 1, 3 min 19 s in slice 3.
- **The workflow's retries are untested in AWS.** Neither run that passed (run 5, and the
  follow-up window's) needed one, so `stream`'s two-starts recovery after a run killed mid-batch
  has run by hand (slices 3 and 4) but never through the workflow. `check`'s and `maintain`'s
  retries, for a start refused seconds after the previous run, are untested too.

After the window the checkpoint (`lhs_stream/`, 46 objects in
`s3://lhs-<acct>-ops/streaming/checkpoints/`) was deleted with the owner's OK (D2). The
console's Metrics charts for slice 4's runs are empty: the job had neither `--enable-metrics` nor
`--enable-observability-metrics`, so Glue published nothing to CloudWatch, and that can't be
added afterwards. Both flags, and `cloudwatch:PutMetricData` (namespace `Glue`) for the job's
role, were added after the window (applied 2026-12-07), and the follow-up window below took the
screenshot.

### Follow-up window (2026-12-07)

One short window closed slice 4's last items: the Glue metrics screenshot, the first AWS run of
the workflow without declared parameters, and the first AWS run of `lhs_stream` maintenance
(below). Opened 18:28:49 UTC (8 to add, 2 to change, 1 to destroy; 2.5 minutes, MSK 2 min 17 s),
closed 18:51:30 to 18:54:15 (1 to add, 2 to change, 8 to destroy); 25.4 minutes, and the next plan
was empty. The window's checkpoint (16 objects) was deleted afterwards with the owner's OK (D2).

| Step | Result |
|---|---|
| `lhs_stream_window`, overrides `{"speed": "1440"}` only | Success, 18:31:33 to 18:49:44 (18 min); resolved 2026-12-05 to 12-06 from the markers |
| `stream` (`jr_577a6dbd…`, 18:35:25 to 18:41:06) | 5 micro-batches, 2,724 events, 0 parse errors; stopped itself, idle 120 s |
| `check` | 2026-12-05: bronze 1,490 = stream 1,490, checksum equal; 2026-12-06: 1,234 = 1,234, checksum equal, 8 spend windows still open (the watermark) |
| `mark_streamed` | `streamed/2026-12-05`, `streamed/2026-12-06` |
| `maintain` (71 s for both tables) | `transaction_events`: data files 40 to 11, manifests 33 to 1, 21,293 rows unchanged, compaction checksummed, watermark kept. `spend_by_minute`: data files 68 to 16, manifests 30 to 1, 9 orphans removed, 21,204 rows unchanged, compaction checksummed |

Cost, from the times and slice 4's billed prices: about $0.50 (MSK 0.42 h $0.32, the endpoints
one started hour on eight endpoint-AZs $0.08, Glue about 0.35 DPU-hours over the three runs
$0.11). That is a third of slice 4's window for the same work plus maintenance: with the
workflow fixed beforehand, the window had no waiting in it but the two OKs.

**The Glue metrics** for the stream run, 18:34 to 18:42 UTC (Glue console, the run's Metrics):

![Glue metrics for the stream run of 2026-12-07](images/streaming/glue-metrics-2026-12-07.png)

What they show is resources, not data. Memory stays under about 5% on the driver and the one
executor. CPU peaks at about 25%, once, while the job starts. The 5 MB read from S3 is the job
loading its code and jars. There's no shuffle, and one executor is active against 98 allowed.
2 DPU is far more than a few thousand events a day need, and also the minimum Glue allows (2
workers): what the window pays for is the job being up, as slice 4 measured. The "Number of
records" chart is empty, and `glue.driver.aggregate.recordsRead` is 0 throughout. Glue counts
streaming records only through its own APIs (`GlueContext.forEachBatch`, DynamicFrames), which
ADR 0013 keeps out of the job. Spark's own Kafka source and `foreachBatch` report nothing to
Glue's metrics. The counts are in the job's batch log lines (1,043, 943, 221, 481, 36) and in
slice 4's rows-arriving figure.

Still open after phase 2: a batch run while a window is open (slice 1's open item; neither
window overlapped a `lhs_daily` run).

## Maintenance for `lhs_stream` (after slice 4)

Status: proposed 2026-12-07, built the same day, and run in AWS the same day as the last step of
`lhs_stream_window` (slice 4's follow-up window: both tables compacted, every guard passed). Slices 3 and
4 left it open. ADR 0018 says the engine that writes a layer maintains it, and ADR 0034 says the
newest stream snapshot must survive, because the watermark lives in its summary and is never
reset.

**What it has to do.** Each 30-second micro-batch appends a few small files to
`transaction_events`, and each MERGE rewrites the files of the `spend_by_minute` days it touches.
So, unlike bronze (one file per landing day), compaction has work to do here. A day replayed at
speed 1440 leaves about 2 batches a minute, each with up to 6 files, one per Kafka partition's
task. Snapshots pile up the same way: one or two per batch.

### M1. Where it runs: `--run-mode maintain` on the stream's own Glue job

**Proposed:** a third run mode of `lhs-stream-transactions` (besides `stream` and
`check`), code in `spark/src/lhs_stream/maintenance.py`.

- **One writer, enforced by Glue.** The job has `max_concurrent_runs = 1`, so a maintenance run
  and a stream run can't overlap: Glue refuses the second start
  (`ConcurrentRunsExceededException`). The rule "never while a stream query runs" then holds by
  construction, not by care.
- **The role already owns the tables.** `lhs-stream-glue` reads, writes and deletes under
  `warehouse/lhs_stream.db/` and updates `lhs_stream` in the catalog. That is everything Iceberg's
  procedures need, so no IAM change.
- **ADR 0018:** the writer maintains. The stream job's code writes these tables, so its code
  maintains them too.
- *Alternative: the bronze job's maintenance (`lhs-bronze-maintenance`) with a database list.*
  The guards are already there, but `lhs-bronze` would need `lhs_stream`'s prefix and catalog
  grants (ADR 0018 rejected the same widening for silver and gold), and nothing would stop it
  from running during a stream run.

### M2. What it does, per table (both tables in parallel)

Built on bronze's helpers (`Layout`, `StepTimes`, the metadata row count, the orphan check), with
three differences:

1. **Compaction over every partition** (`rewrite_data_files`, `min-input-files 2`), not only days
   older than a week: bronze's age cut is there to avoid recompacting days that a rerun is about
   to replace, and stream partitions aren't replaced (a day is streamed once).
2. **Expiry keeps the newest stream commit.** Compaction and `rewrite_manifests` add snapshots
   without `lhs.watermark-us`, so bronze's `retain_last => 1` would keep the compaction and
   expire the watermark. A new window would then start with no watermark, and every closed
   window would count again. On `transaction_events`, `older_than` is the earlier of `now -
   snapshot_days` and the commit time of the newest snapshot that has a watermark. That snapshot
   and every later one stay. `spend_by_minute` has no watermark (its idempotence is in its rows),
   so it gets the plain rule.
3. **Guards.** Bronze's, plus two:
   - the row count from metadata is the same at the end as at the start;
   - orphan removal deleted no file the table still references;
   - **every compaction still on record is checksummed.** That means every `replace` snapshot
     that added data files and whose parent is still kept, not only this run's: the parent's
     checksum over every column must equal the snapshot's. So a retry can't hide a failure.
     Compaction commits before its guard runs, so a retried run would find nothing to compact
     and, with bronze's "this run's compaction" rule, pass. The tables are small, so re-checking
     a compaction from an earlier run in the same week costs seconds;
   - **the watermark is unchanged:** the newest watermark snapshot (its id and value) is the
     same at the end. That also catches a stream commit during maintenance.

   Any difference fails the run (`MaintenanceChangedData`). `--verify full` checksums both tables
   before and after, as bronze's does.

### M3. When and how it's triggered: the last step of `lhs_stream_window`, and by hand

**Proposed:** a `maintain` task after `mark_streamed` (GlueJobOperator, `--run-mode
maintain`; 2 retries 30 s apart for the start refused seconds after the check run ends, as
`check` has). It runs once the stream run has ended (the workflow's order), with Glue's
one-run limit as the hard guarantee. The workflow is the only thing that changes these tables, so
maintaining right after it means maintenance can't be forgotten. After `mark_streamed`, a failed
maintenance doesn't take back the day's proof. It costs about 4 minutes of open window, about
$0.10 (MSK, endpoints and 2 DPU). The runbook also runs it by hand, inside or outside a window
(without a window the job has no VPC connection and needs none: S3 and the catalog are all it
reaches).

- *Alternative: by hand only, after closing.* Cheaper (Glue only, about $0.03), but nobody runs
  it, and the small files are back each window.
- *Alternative: in `lhs_daily` beside bronze's maintenance.* The tables change only in windows, so
  a daily gate would almost always do nothing. And it would be a second workflow starting the
  stream job, so a daily run could collide with an open window's stream (Glue would refuse the
  start, so the run fails rather than corrupting data, but the run still fails).

**Retention:** 7 days of snapshots and 3 days for orphans, as bronze. Right after a window, expiry
removes only earlier windows' snapshots. This window's stay a week, so it can be time-travelled
while it's discussed.

### As built (2026-12-07)

Code: `spark/src/lhs_stream/maintenance.py`, `--run-mode maintain` in
`spark/glue/stream_entry.py`, `stream maintain` in `lhs_stream/cli.py` (local warehouse),
`spark/tests/test_stream_maintenance.py`, the `maintain` task in
`airflow/workflows/lhs_stream_window.yaml.tftpl`, the runbook's "Maintain" section. Terraform: no
resource change. The apply uploads the new entry script and code zip, and redeploys the workflow;
the owner approved it and it was applied on 2026-12-07, before the follow-up window (plan: 1 to
add, 4 to change, 1 to destroy).
The changes are the shared `spark/src` zip (`bronze_code`, `stream_code`), `stream_entry`, and
the workflow; the add and destroy are its content-addressed YAML object.

Tests: 10 in `spark/tests/test_stream_maintenance.py` (local Iceberg, no network, a day streamed
in micro-batches of 10). They cover compaction to one file with the data's checksum unchanged,
the watermark snapshot kept and `stream check` still passing, and a next window's query carrying
the watermark on. A counter-test shows that bronze's `retain_last => 1` after a compaction loses
the watermark. They also cover recent snapshots kept by age; a tampered compaction failing, and
its retry failing too; a stream commit during maintenance failing the watermark guard; `--verify
full`; and old and young orphans.

Found while building:

- **The last window's small files outlive maintenance.** The kept watermark snapshot still
  references them, so expiry can't delete them, even though compaction replaced them in the
  current snapshot. They go once a later window's commits make a newer snapshot the newest
  stream commit and a week passes. At this size (kilobytes per day) that is nothing. It is the
  price of keeping the watermark in a snapshot summary (ADR 0034) rather than in a table
  property or a small table of its own. That alternative was considered and not taken: it would
  change the job and ADR 0034 for no measurable saving.
- **`rewrite_data_files` with no options needs 5 files in a group** (`min-input-files`
  defaults to 5), so a day of a few batches isn't compacted. The stream passes 2, as bronze does.

## ADRs

- [0029](adr/0029-streaming-runs-in-windows-switched-by-a-terraform-variable.md): streaming
  runs in windows, switched by a Terraform variable (D1, D2, D9).
- [0030](adr/0030-kafka-messages-are-landing-rows-keyed-by-transaction-id-as-json.md): Kafka
  messages are landing rows, keyed by transaction id, as JSON, replayed by `sim stream` (D3, D4).
- [0031](adr/0031-streaming-job-is-engine-neutral-pyspark-with-sparks-kafka-source.md): the
  streaming job is engine-neutral PySpark on Glue 6.0 with Spark's own Kafka source (D5).
- [0032](adr/0032-glue-reaches-the-vpc-through-interface-endpoints-not-a-nat.md): Glue
  reaches the VPC through interface endpoints, not a NAT (D6).
- [0033](adr/0033-the-stream-is-proven-against-the-batch-row-for-row.md): the stream is
  proven against the batch, row for row (D7).
- [0034](adr/0034-the-aggregate-keeps-its-own-watermark-in-the-snapshot-summary.md)
  (slice 3): the aggregate keeps its own watermark, in the snapshot summary (D5).

## Out of scope for this phase

- Silver and gold from the stream (and any merge of stream and batch into one table).
- Avro, a schema registry and data contracts (phase 3).
- Real-time decisions (approving or declining an authorization in the stream).
- Snowflake and Databricks (the "Later" item).
- Throughput tests and scale 1.

## Decisions for the owner

All accepted by the owner on 2026-12-02.

1. D2: the window switch is a variable in `terraform/lakehouse`, not a separate root.
2. D3: JSON messages that are landing rows, keyed by transaction id; Avro and the registry wait
   for phase 3.
3. D4: the producer is a `sim stream` command that replays landing days, with a speed-up and a
   seeded shuffle.
4. D5: `lhs_stream` lives in the `spark/` project and uses Spark's Kafka source, not Glue's
   connector; one raw table and one watermarked aggregate.
5. D6: interface endpoints with the window instead of a NAT gateway.
6. D7: the stream-vs-batch check is the headline proof.
7. D9: a 6-hour job timeout and an 8-hour MSK alarm as the cost guards (the alarm was never
   built: ADR 0029's amendment, 2026-12-07).

## Sources (searched 2026-12-02; figures to be re-checked in slice 1)

- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/)
- [MSK Serverless developer guide](https://docs.aws.amazon.com/msk/latest/developerguide/serverless)
- [AWS Glue pricing](https://aws.amazon.com/glue/pricing)
- [AWS Glue 6.0 price reduction and Iceberg v3](https://aws.amazon.com/about-aws/whats-new/2026/08/aws-glue-6-0-price-reduction-iceberg-v3/)
- [Streaming ETL jobs in AWS Glue](https://docs.aws.amazon.com/en_us/glue/latest/dg/add-job-streaming.html)
- [Glue streaming from MSK Serverless with IAM authentication](https://aws.amazon.com/blogs/big-data/securely-process-near-real-time-data-from-amazon-msk-serverless-using-an-aws-glue-streaming-etl-job-with-iam-authentication)
- [Migrating to AWS Glue 6.0](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-60.html)
