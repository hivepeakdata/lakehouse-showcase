# ADR 0033: The stream is proven against the batch, row for row

- Status: Accepted by the owner, 2026-12-02
- Date: 2026-12-02

## Context

The stream carries the same landing rows that the batch path loads into bronze (ADR 0030), so
the two can be compared exactly. Earlier phases prove their claims with checks rather than
assertions: `bronze check` (bronze vs landing), reconciliation (silver vs truth, ADR 0017), the
cross-engine check (MotherDuck vs Athena) ([streaming design](../streaming-design.md) D7).

## Decision

**`stream check --day D`,** in `lhs_stream`, run with read-only credentials or as a Glue job run.
For each replayed landing day it compares `lhs_stream.transaction_events` with
`lhs_bronze.transactions` where `_landing_date = D`, and fails on any difference:

1. row counts equal, after removing rows read twice from the same Kafka partition and offset
   (a window that re-reads a day);
2. an order-independent checksum of the data columns equal, lineage columns left out as in
   bronze's comparisons;
3. no `_parse_error` rows;
4. `spend_by_minute` totals equal the events' totals minus the late events it reports.

It is the phase's headline proof.

## Alternatives considered

- **Counts only:** would miss a parsing or type error that keeps the row but changes a value.
- **Comparing with truth:** the stream carries corrupted landing rows, so truth would differ by
  design; bronze is the like-for-like reference.

## Consequences

- A replayed day needs that day already in bronze; the check names days missing on either side.
- Duplicates and late rows from landing must survive the stream unchanged, which the raw table
  (ADR 0031) guarantees.
- The check reads `lhs_bronze.transactions`, so the streaming role gets read access to it, and
  nothing in truth (ADR 0017).
