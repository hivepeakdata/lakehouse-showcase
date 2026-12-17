# ADR 0052: Landing equals BigQuery equals Snowflake, row for row, with duplicates reported

- Status: Accepted, 2026-12-16 (phase 5 D6, accepted by the owner on 2026-12-16; the BigQuery
  side built in slice 1, the Snowflake side and the refused-file rule in slice 2)
- Date: 2026-12-16

## Context

Phase 5 lands the same events in two warehouses on two clouds (ADR 0050). The repo proves such
claims with checks rather than assertions: `bronze check`, reconciliation against truth
(ADR 0017), the cross-engine fingerprint, and `stream check`, the stream against the batch row
for row (ADR 0033). This path needs the same.

What makes it harder than `stream check`:

- **Pub/Sub delivers at least once,** to each subscription independently, so either table may
  hold a message twice, and differently.
- **The publisher can duplicate too.** When the client re-publishes after a transient error and
  the first attempt had landed, the copy has a new message id (slice 1, "After review").
- **Landing has identical rows of its own** (ADR 0008), which must all arrive, so the data alone
  can't say which copy is a retry.
- **Snowpipe can refuse a file** and carry on with the next. The refused rows are simply absent,
  and the pipe's own history is the only place that says why.

## Decision

**`gcp check --from D1 --to D2`,** in `gcp/`, for days that were replayed (the day comes from
what was replayed, never the clock). For each day it reads landing's `transactions` (S3, as
`lhs-showcase-readonly`), BigQuery's rows (as `lhs-check`, impersonated, no key) and Snowflake's
(as `LHS_GCP_CHECK`, secondary roles off), and for each warehouse:

1. **Removes duplicate deliveries, and reports them.** A message is its `replay_id` (stamped on
   every message by each `sim stream` run) with `_event_seq` (the row's place in its day), or
   its `message_id` when it has no `replay_id`. Copies of one message are removed, counted and
   listed by message id. At-least-once delivery shows up as a number, not a failure.
2. **Compares the data columns as multisets,** on one canonical text key per row built the same
   way on every side (decimals at scale 9, instants as epoch microseconds, dates as ISO text,
   nulls as `\N`). Every landing row must arrive as many times as landing has it, and nothing may
   be left over. The same rows under another `replay_id` are a second replay of the day: extra
   rows, a failure.
3. **Snowflake only: fails on refused files that held the day.** It reads `COPY_HISTORY` for the
   pipe over its 14 days. For each file not `Loaded`, it reads the file's `_landing_date` values
   from the stage, with no conversion, so the value the pipe refused can't stop the read. A
   refused file fails exactly the days its rows held; a file that can't be read fails every day
   checked. It also prints the pipe's state and pending files.
4. **A refused file can be recovered, and the check sees it.** Snowpipe never retries a file it
   failed, `ALTER PIPE ... REFRESH` included. Once the cause is fixed, `sf gcp-reload <file>`
   runs the pipe's own `COPY` statement (from `DESC PIPE`) limited to that file, and refuses a
   file already `Loaded` (a manual COPY doesn't read the pipe's load history, so it would load
   twice). A refused file counts as recovered once any load of it, the pipe's or a manual one, is
   `Loaded`: with `SKIP_FILE` a load is the whole file or nothing. A manual attempt that fails
   changes nothing (runbooks/gcp.md, "Recovering a file the pipe refused").

**A day passes only when both warehouses pass.** `--side` can narrow the check to one
warehouse, which the output says. A day neither has passes nothing: zero landing rows is a
failure ("was the day replayed?").

## Alternatives considered

- **Counts only, or an order-free checksum as in ADR 0033:** a checksum can't say which rows
  differ or report duplicates. The multiset comparison names samples of missing and extra
  transaction ids, which is what someone fixing it needs.
- **Dedupe on the data:** would merge landing's own duplicate rows, which must both arrive.
- **Dedupe on `message_id` only** (slice 1 as first built): counts a publisher retry as an extra
  row, the same verdict as replaying the day twice.
- **Fail on any pipe error in the window:** one refused file on a day nobody is checking (slice
  2's `gcp pipe-refusal` probe, dated 2000-01-02) would fail every day for 14 days. Reading the
  refused file's days fails exactly the days it could have hurt.
- **Count a refused file as fixed when it is the latest entry's status that is Loaded,** or
  ignore manual loads: the first would let a later failed manual attempt re-fail a file the pipe
  had loaded; the second would leave a recovered day failing for 14 days.
- **Ignore `COPY_HISTORY` and trust the row comparison:** a missing row would still fail the
  day, but a file refused because of a copy (a duplicate delivery with a bad value) would pass
  unseen. The pipe's own record is cheap to read.
- **Comparing with truth, or with bronze:** landing is what was published, row for row,
  corrupted rows included; truth differs by design and bronze is a step further from the source.

## Consequences

- The check sees only what differs from landing: a value either warehouse accepted that landing
  also has passes, and one it changed or invented fails the day. Rows with no landing day (the
  probes', on 2000-01-01 and 2000-01-02) are never compared, so they need excluding by their
  `probe` attribute in anything that reads the raw tables.
- The check needs three identities, all read-only and none with a key: the AWS read-only
  profile, `lhs-check` by impersonation, and the owner's Snowflake key pair taking
  `LHS_GCP_CHECK`, a role that can read the table, monitor the pipe and read the stage, nothing
  else.
- It uses Snowflake's warehouse `LHS_WH`, on the trial. (Written as "X-Small, one-minute
  auto-suspend: about a minute of credit per run". Amended 2026-12-16: `LHS_WH` is an adaptive
  warehouse, billed per query; a run's few queries cost thousandths of a credit. See
  `docs/cost.md` 3c, "Correction".)
- A failed file is attributed by its content only while it is still in the bucket (30 days) and
  in `COPY_HISTORY` (14 days). After that the check can't see it, which is why it runs right
  after a replay, not weeks later.
- The warehouses don't refuse the same things: slice 2's probes found BigQuery dead-letters a
  timestamp past year 9999 that Snowflake stores, and Snowflake refuses a decimal past
  `NUMBER(18,2)` that BigQuery's NUMERIC stores. Each refusal shows up on its own side (the
  dead-letter topic, `COPY_HISTORY`), and a day passes only when both sides do.
- The rules are the same on both sides, in one module (`compare.py`), tested on local frames:
  only the readers differ, and each turns its warehouse's types into the same canonical text.
