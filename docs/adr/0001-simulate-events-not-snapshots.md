# ADR 0001: Simulate events over time, not a one-time snapshot

- Status: Accepted
- Date: 2026-11-10

## Context

The showcase needs source data for an expense-management product. The simplest approach is a
one-time generator that writes each table once, with final statuses. Real source systems don't
behave that way: transactions are authorized, sit pending, then clear or get canceled; accounts
are suspended and closed; extracts arrive daily, sometimes late, sometimes duplicated.

A static dump would leave the bronze → silver layers with almost nothing to do, give the
orchestrator no real recurring job, and require a second, separate generator for streaming.

## Decision

The simulator advances a clock one day at a time. Each day it applies lifecycle changes to
existing entities, creates new ones, and emits that day's inserts and updates as a daily batch
per table (`_op`, `_extracted_at`, `_batch_id` metadata). A backfill is the same loop run from the
start date. Corruption (duplicates, late arrivals, schema drift) is applied after clean generation
to the emitted files only.

## Consequences

- Silver models must deduplicate, keep the latest version of each row (MERGE / incremental), and
  handle late and duplicated batches: the core skills the project is meant to show.
- Airflow gets a meaningful daily task (`sim day --date {{ ds }}`), with backfills that behave like
  real ones.
- Phase 2 streaming reuses the same event source by publishing transaction events to Kafka.
- More complex to build than a snapshot generator: the simulator must keep state between days and
  track changes. Mitigated by building in slices with invariant tests.
- Generation is slower than a pure vectorized dump; acceptable at the target scales, and each day's
  work is still vectorized.
