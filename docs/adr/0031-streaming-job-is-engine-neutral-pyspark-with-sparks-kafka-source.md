# ADR 0031: The streaming job is engine-neutral PySpark with Spark's own Kafka source

- Status: Accepted by the owner, 2026-12-02 (extends ADR 0013 to streaming)
- Date: 2026-12-02

## Context

Bronze runs as Glue 6.0 jobs whose code is plain PySpark; only the entry point knows about Glue
(ADR 0013). The streaming job reads Kafka (MSK Serverless, IAM authentication) and writes Iceberg
tables in the Glue catalog ([streaming design](../streaming-design.md) D5).

## Decision

1. **A new package `lhs_stream` in the `spark/` uv project,** with its own entry point
   `spark/glue/stream_entry.py`, sharing bronze's pinned versions (pyspark 4.1, Iceberg 1.11),
   jar cache and test set-up. The job takes a `SparkSession` and a streaming source DataFrame.
2. **Source: Spark's Kafka source** (`spark-sql-kafka`, the Scala 2.13 build for Spark 4.1) with
   the MSK IAM auth jar, configured in the entry point; not Glue's `GlueContext` Kafka connector.
3. **Sink: `foreachBatch`, a 30-second trigger.** Each micro-batch appends to
   `lhs_stream.transaction_events` and merges closed windows into `lhs_stream.spend_by_minute`.
   Each write is idempotent on the batch id, so a batch replayed after a crash is skipped.
4. **`transaction_events` is raw,** like bronze (ADR 0014): the parsed columns plus Kafka lineage
   (`_topic`, `_kafka_partition`, `_offset`, `_kafka_ts`), `_ingested_at`, `_micro_batch_id`,
   `_run_id`, `_parse_error` and `_raw`; partitioned by `_landing_date`; no deduplication, no
   renames. (Amended 2026-12-03, slice 3: first `_partition` and `_batch_id`; landing already has
   a `_batch_id` column, and Iceberg reserves `_partition`.)
5. **`spend_by_minute`** counts and sums authorizations per account and one-minute event-time
   window, by status, with a 10-minute watermark on `updated_at`. Events behind the watermark are
   kept in `transaction_events` and counted by the check, not silently lost.
6. **Checkpoints in `s3://lhs-<acct>-ops/streaming/checkpoints/<query>/`.** The job maintains
   its own tables (ADR 0018).
7. **Tests use a `MemoryStream` (or file source) and local Iceberg,** no Kafka and no network.

## Alternatives considered

- **Glue's DynamicFrame Kafka connector:** less configuration, but Glue-only code, against
  ADR 0013.
- **Glue 6.0 real-time mode:** sub-second latency for stateless jobs; this job is stateful and
  doesn't need it.
- **EMR Serverless:** another service and role for no gain at this size.
- **Amazon Data Firehose to Iceberg:** no Spark, so it wouldn't show what the phase is about.
- **The Iceberg streaming sink without `foreachBatch`:** simpler for one table, but one query
  can't write two tables, and the merge into the aggregate needs batch semantics.

## Consequences

- The same code runs on a laptop, on Glue, or on another Spark (EMR, Databricks) with a new
  entry point.
- Glue 6.0 needs the MSK IAM jar through `--extra-jars`; slice 1 proved the combination.
  (Amended 2026-12-03, slice 3: Glue 6.0 ships its own build of Spark's Kafka source,
  `spark-sql-kafka-0-10_2.13-4.1.1-amzn-0`, and loads it ahead of the uploaded one, so the job
  runs on Glue's build. That build fails the first batch after a restart when the batch is a
  replay, after the batch has committed; a second start recovers. `--user-jars-first true` would
  load the uploaded jar instead; untested.) (Amended 2026-12-05, slice 4: tested.
  `--user-jars-first true` does load the uploaded `spark-sql-kafka-0-10_2.13-4.1.1.jar`, and the
  first restart after an unfinished batch fails the same way, a `NullPointerException` in
  `KafkaMicroBatchStream.metrics` after the replayed batch commits. The bug is in Spark 4.1.1's
  Kafka source, not in Glue's build. The job keeps the default (Glue's build) and the two-starts
  recovery: the runbook says so, and `lhs_stream_window` retries the stream task twice.)
- The job owns two more Iceberg tables to compact and expire.
