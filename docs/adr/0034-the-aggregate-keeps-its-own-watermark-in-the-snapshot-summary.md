# ADR 0034: The aggregate keeps its own watermark, in the snapshot summary

- Status: Accepted by the owner, 2026-12-03 (proposed in slice 3)
- Date: 2026-12-03

## Context

ADR 0031 has one streaming query whose `foreachBatch` writes two tables: the raw
`transaction_events` and `spend_by_minute`, per account, one-minute event-time window and
status, with a 10-minute watermark on `updated_at`
([streaming design](../streaming-design.md) D5). Inside `foreachBatch` each micro-batch is a
static DataFrame, so Spark's `withWatermark` and its state store can't serve this sink: they
work on the streaming plan, and a stateful aggregation there would make the batch the aggregate,
not the raw events. A second query for the aggregate would read Kafka twice, keep a second
checkpoint, and report late events only as a progress metric that nothing stores, which the
check (ADR 0033, point 4) can't use.

## Decision

1. **The job keeps the watermark itself, with Spark's rule:** after batch B it is
   max(previous watermark, latest `updated_at` in B − 10 minutes); an event is late when its
   window ended at or before the watermark that held when its batch started.
2. **The watermark is stored in the snapshot summary of each `transaction_events` append**
   (`lhs.watermark-us`, with `lhs.watermark-before-us`, `lhs.query-id`, `lhs.batch-id`), so it
   commits atomically with the rows it describes. It is never reset: a new window's query
   carries it on, so a closed window is never counted twice.
3. **A closed window's counts are read back from `transaction_events`** in the batch that closes
   it: every event the table holds for that window arrived while it was open. Later events for it
   add to `late_events` and `late_amount` of the same row. So for every closed window
   `events + late_events` equals the events the raw table holds, which `stream check` proves.
4. **Idempotence:** the append is skipped when a snapshot with the batch's query id and batch id
   exists; each `spend_by_minute` row records the query and micro-batch that last changed it,
   and the MERGE skips rows this batch already changed.

## Alternatives considered

- **Spark's `withWatermark` in a second query:** the textbook watermark, but a second Kafka read
  and checkpoint, and late events visible only as a metric.
- **`applyInPandasWithState` / `transformWithState` emitting both raw rows and aggregates:**
  every event would pass through keyed state for no gain.
- **Keeping open windows as partial rows in `spend_by_minute`:** readers would see unfinished
  counts; the design asks for closed windows only.

## Consequences

- The watermark logic is ours to test (it is: `spark/tests/test_stream.py`), and someone
  reading the code won't find `withWatermark`.
- Expiring old snapshots is harmless while the newest stream commit is kept; a maintenance job
  for `lhs_stream` (ADR 0018) must keep it.
- The last ten minutes of a replay stay open until later events arrive; the check reports them.
