# Streaming design (card authorizations through Kafka and Spark Structured Streaming)

Status: decided (2026-12-02): D1 by the owner (AWS, in demo windows); the owner accepted every
recommendation in D2-D9 the same day. Recorded in ADRs 0029-0033. Slice 1 (the AWS gate) passed
on 2026-12-03 (see its as-built section); slice 2 (the producer) is next.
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
- **`transaction_events`:** the parsed columns plus Kafka lineage (`_topic`, `_partition`,
  `_offset`, `_kafka_ts`), `_ingested_at`, `_batch_id`, `_run_id`. Partitioned by
  `_landing_date`. Raw like bronze: no dedup, no renames (ADR 0014's rule, applied to a second
  bronze).
- **`spend_by_minute`:** per account and one-minute event-time window, the count and amount of
  authorizations, split by status, with a 10-minute watermark on `updated_at`. An event older
  than the watermark is not lost (it is in `transaction_events`); it just doesn't update a closed
  window, and a counter in the check reports how many did so. This is the part that shows
  watermarks, state and late data.
- **Exactly once:** the checkpoint holds offsets and state; Iceberg commits are atomic, and each
  `foreachBatch` write is idempotent on `_batch_id` (a replayed batch after a crash is detected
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
cluster's existence past 8 hours emails the owner. What the owner can quote, once measured: "an hour
of streaming costs about $1.50; left on, it would cost forty times our monthly budget, so it runs
when someone watches."

## Terraform

All in `terraform/lakehouse`, new file `streaming.tf`. Behind `streaming_enabled`: the MSK
Serverless cluster and its security group, the Glue NETWORK connection and its security group,
the interface endpoints, the MSK alarm. Always present: the `lhs_stream` Glue database, the roles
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

## As built: slice 1 (2026-12-03)

One window, 14:12 to 14:29 UTC (about 17 minutes, MSK for 14 of them). Code: commit `de057e1`
(`terraform/lakehouse/streaming.tf`, `spark/glue/stream_gate.py`,
`scripts/stream_gate_produce.py`, `spark/scripts/fetch_stream_jars.sh`).

| Check | Result |
|---|---|
| Open the window (`apply`, 40 added, 1 changed, 3 replaced) | Pass, 2 min 27 s. MSK Serverless took 2 min 18 s; the four endpoints 43-63 s. The 3 replaced were the batch task definitions, repinned to the new image (it adds `confluent-kafka` and `aws-msk-iam-sasl-signer-python` to the simulator environment) |
| Producer on Fargate, IAM auth (OAUTHBEARER through AWS's signer) | Pass: created `lhs.gate.v1` (6 partitions), 1,000/1,000 delivered in 0.1 s, idempotent, `acks=all`. Run twice |
| Glue 6.0, Spark's Kafka source and the MSK IAM jar (D5) | Pass with the jars at the versions Spark 4.1.1's pom names (`spark-sql-kafka-0-10_2.13` 4.1.1, `kafka-clients` 3.9.1, `commons-pool2` 2.12.1, `aws-msk-iam-auth` 2.4.0 `all`): no classpath conflict with Glue's own libraries |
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
7. D9: a 6-hour job timeout and an 8-hour MSK alarm as the cost guards.

## Sources (searched 2026-12-02; figures to be re-checked in slice 1)

- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/)
- [MSK Serverless developer guide](https://docs.aws.amazon.com/msk/latest/developerguide/serverless)
- [AWS Glue pricing](https://aws.amazon.com/glue/pricing)
- [AWS Glue 6.0 price reduction and Iceberg v3](https://aws.amazon.com/about-aws/whats-new/2026/08/aws-glue-6-0-price-reduction-iceberg-v3/)
- [Streaming ETL jobs in AWS Glue](https://docs.aws.amazon.com/en_us/glue/latest/dg/add-job-streaming.html)
- [Glue streaming from MSK Serverless with IAM authentication](https://aws.amazon.com/blogs/big-data/securely-process-near-real-time-data-from-amazon-msk-serverless-using-an-aws-glue-streaming-etl-job-with-iam-authentication)
- [Migrating to AWS Glue 6.0](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-60.html)
