# ADR 0029: Streaming runs in windows, switched by a Terraform variable

- Status: Accepted by the owner, 2026-12-02
- Date: 2026-12-02

## Context

Phase 2 streams card transactions through Kafka into Iceberg with Spark Structured Streaming
([streaming design](../streaming-design.md) D1, D2, D9). The managed pieces bill by the hour
while they exist, whatever the traffic: MSK Serverless about $0.75 a cluster-hour, a 2-DPU Glue
6.0 streaming job about $0.62 an hour (prices to be checked in slice 1). Always on, that is
about $1,000 a month against a $25 budget. The data itself (under 1 MB a day at scale 0.1) adds
well under a cent.

For the product, frequent batch (the same Spark code on an `availableNow` trigger every few
minutes) would be enough. The owner streams anyway because the project exists to show the
technology: Kafka, offsets, checkpoints, watermarks and exactly-once delivery to Iceberg.

## Decision

1. **Streaming runs in AWS, in windows of a few hours,** with MSK Serverless and a Glue 6.0
   streaming job, and is torn down after each window (ADR 0012).
2. **The switch is a `streaming_enabled` variable in `terraform/lakehouse`** (default `false`).
   Everything that bills by the hour sits behind it: the MSK cluster, the Glue VPC connection,
   the interface endpoints (ADR 0032), the alarm. What costs nothing idle is always present: the
   `lhs_stream` database, the roles, the Glue job and ECS task definitions.
3. **Opening and closing a window is an apply each,** with the owner's OK every time (CLAUDE.md).
4. **Two cost guards:** a 6-hour timeout on the Glue streaming job, and a CloudWatch alarm that
   emails the owner when the MSK cluster has existed for more than 8 hours. (Amended
   2026-12-07: the alarm was never built. `terraform/lakehouse/streaming.tf` has the 6-hour
   timeout on both streaming jobs and no alarm, so the alarm in point 2 doesn't exist either.
   A forgotten window is caught only by the timeout, which ends the job but not the cluster
   or the endpoints, and by the `lhs-monthly-cost` budget's alerts. Every window so far was
   closed by hand within 95 minutes.)
5. **The Iceberg tables survive a window; the checkpoint doesn't.** A checkpoint's offsets mean
   nothing against a new cluster, so it is deleted with the topic.

## Alternatives considered

- **Always on:** about forty times the budget, for traffic a batch job would serve.
- **A separate `terraform/streaming` root:** a smaller blast radius, but a second state and
  cross-root references for a handful of resources.
- **Keep MSK up, start and stop only the job:** MSK Serverless bills per cluster-hour while it
  exists.
- **Local Docker Kafka and Spark first:** free to iterate, but the AWS story would come last.
  Local Kafka remains available for an optional end-to-end run.
- **One self-managed broker on Fargate:** cents an hour, but you run Kafka yourself and it isn't
  production-shaped.

## Consequences

- A window costs about $1.50 an hour; two 4-hour windows a month fit the budget.
- Nothing streams between windows; the stream tables show only replayed days.
- The honest interview answer is part of the record: "for this volume I'd run frequent batch; I
  streamed to show the technology, and the cost is why it runs in windows."
- MSK cluster creation time (minutes) is paid at the start of every window; slice 1 measures it.
