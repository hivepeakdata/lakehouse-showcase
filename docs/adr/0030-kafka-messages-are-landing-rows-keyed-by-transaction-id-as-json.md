# ADR 0030: Kafka messages are landing rows, keyed by transaction id, as JSON

- Status: Accepted by the owner, 2026-12-02. Message format superseded by [ADR 0041](0041-kafka-messages-are-avro-under-the-glue-schema-registry.md) (2026-12-08): v2 is Avro under the Glue Schema Registry; v1 and this ADR's JSON stay as the record of phase 2.
- Date: 2026-12-02

## Context

The streaming phase needs a producer and a message format
([streaming design](../streaming-design.md) D3, D4). ADR 0001 reserves the simulator as the one
event source for batch and streaming. The simulator writes each day's `transactions` to landing
as parquet: an insert per authorization, an update when it clears or cancels, with the landing
corruptions (duplicates, late rows, null `merchant_id`, raw descriptors, the 2024-07-01 rename
of `merchant_name` to `merchant_descriptor`; ADR 0008). Generation is stateful (ADR 0007).

## Decision

1. **The producer is a `sim stream` command in the simulator package,** run as an ECS task from
   the pipeline image under the role `lhs-stream-producer`. It **replays landing days** read from
   S3; it doesn't generate.
2. **One message per landing row of `transactions`,** on topic `lhs.transactions.v1`, 6
   partitions:
   - key: the transaction `id`, so a transaction's events stay in order on one partition;
   - value: JSON of the landing row's columns as they are (both `merchant_name` and
     `merchant_descriptor` where present), plus `_landing_date` and `_event_seq`;
   - timestamp: the row's `updated_at` (event time).
3. **Replay order and pace:** each day's rows ordered by `updated_at` then `id`, gaps divided by
   `--speed` (default 1440, a day in a minute; 0 = as fast as possible). `--shuffle-seconds S`
   delays a seeded share of events by up to S event-time seconds, so late events are
   reproducible.
4. **Idempotent production with `acks=all`, IAM SASL authentication,** no secrets (ADR 0009).
5. **The consumer parses with a schema generated from `platforms.yml`** and keeps what doesn't
   parse, flagged, instead of dropping it.

## Alternatives considered

- **Avro with the Glue Schema Registry:** the production-grade choice and the start of phase 3's
  data contracts; deferred there, since it adds a registry, serializers and compatibility rules
  this phase doesn't need.
- **Clean truth rows instead of landing rows:** cleaner events, but the stream could then not be
  compared with bronze row for row (ADR 0033), and duplicates and late rows are real stream
  behaviour anyway.
- **Generating events live:** would need the simulator's saved state in the producer and make the
  comparison with batch inexact.
- **A separate producer project:** the simulator already owns the spec's types and ADR 0001
  assigns it this job.

## Consequences

- The stream carries exactly what batch landing carries, so the check can demand equality.
- Message size is about 700 bytes; volume is set by the replayed days and `--speed`, not by
  real time.
- Changing the message to Avro later means a new topic version (`v2`), not an in-place change.
