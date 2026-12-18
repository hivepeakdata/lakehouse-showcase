# ADR 0053: Beam on Dataflow only in a window, proven equal to `spend_by_minute`

- Status: Accepted 2026-12-18 (phase 5 slice 5, optional): the owner approved the window's
  first apply, and the run passed (see "As run" below). The number was reserved by the phase 5
  design.
- Date: 2026-12-17

## Context

D3 kept Dataflow out of phase 5's main path: at about 2,000 messages a day the subscriptions do
everything a pipeline would, and streaming workers bill by the hour (ADR 0050). Slice 5 exists so
the owner can say they wrote a Beam pipeline and ran it on Dataflow, for a GCP-ingestion,
Snowflake-warehouse shop, without a stage that has no job in the path. Its job is a comparison:
the same per-minute aggregate as phase 2's Spark job, `lhs_stream.spend_by_minute` (ADRs 0031,
0034), computed by Beam from the same events, and proven equal minute for minute.

Four things had to be settled first (phase 5 design, "As built: slice 5", with sources):

- **Event time on Pub/Sub.** Dataflow's Pub/Sub source takes an element's timestamp, and
  computes its watermark, only from a message attribute; otherwise it uses publish time. A
  replay publishes days weeks old, so on publish time every event would be late.
- **What "the same watermark" can mean.** Spark's job keeps its own watermark (latest
  `updated_at` seen minus 10 minutes, judged per micro-batch) because Kafka can't say what is
  unread. Dataflow reads the event times still in the subscription's backlog, through a tracking
  subscription it creates. The two can't be made to close the same window at the same moment.
- **Permissions.** That tracking subscription needs `pubsub.subscriptions.create`, `.consume` and
  `.delete` on the project, which would let the worker pull from any subscription, Snowflake's
  notification subscription included.
- **The reference.** The streaming stack (MSK) is torn down, so no new day can go through Spark.
  Spark's table holds the days phase 2 and phase 3 streamed, mixing landing days in a window and
  leaving the last ten minutes of a replay open.

## Decision

1. **The job runs only in a window, and Terraform keeps only what outlives it.** In
   `terraform/gcp/beam.tf`: the job's own pull subscription `lhs-transactions-beam`, the output
   table `lhs_gcp.spend_by_minute`, a network with one subnet and no public IPs, a staging bucket,
   and the worker service account `lhs-beam` (no key, ADR 0049). The worker's grants exist only
   while `beam_window = true`, as `streaming_enabled` switches MSK (ADR 0029). The job itself is
   started and drained by `scripts/beam_window.sh`, which refuses to start with the window closed
   or a job running, cancels a job that never reaches RUNNING, and after a drain confirms no job
   is left. A running job is not infrastructure to keep.
2. **Event time is an attribute the producer stamps,** `event_time`: `updated_at` in
   milliseconds, the value Kafka's message timestamp already carries (ADR 0030). The pipeline
   re-stamps each element from the body's `updated_at` (microseconds), so windows are decided by
   exactly the value Spark uses; the attribute drives only the watermark.
3. **The definition is mirrored; the watermark is each engine's own.** Same key (account, one-
   minute event-time window aligned to the epoch, status; nulls as values), same validity rule
   (decoded, with `_landing_date` and `updated_at`), same measures (count; signed sum of
   `amount`, so refunds net off; 0 when every amount is null), and late data counted in its own
   columns, never dropped silently. In Beam that is `AfterWatermark(late=AfterCount(1))`,
   discarding: the on-time pane is `events`, each late pane `late_events`. Beam must bound
   lateness where Spark doesn't: one year, so no replay of a past day loses an event.
4. **The proof compares totals, and reports the split.** ADR 0034's identity says a window's
   `events + late_events` is every valid event in it, whichever engine split it. `gcp
   beam-check --job J --day D` requires Beam's per-key totals to equal (a) `spend_by_minute`'s
   rule applied to landing day D, for every key, and (b) Spark's own table, read read-only through
   Glue, on every closed window starting on D whose events all landed on D. It reports the
   on-time/late split, keys open in Spark, keys mixing landing days, and copies of a pane (a
   retried insert), which it removes, as `gcp check` reports duplicate deliveries (ADR 0052).
   The day replayed is one Spark streamed (2026-12-07), so (b) runs on real Spark output.
5. **The worker is as small and closed as Dataflow allows:** one `n1-standard-1`, Streaming
   Engine (Beam's default for Python, not optional since 2.45), autoscaling off, no external IP,
   Private Google Access for Google's APIs and the SDK container, no Cloud NAT. The pipeline ships
   as a wheel with no requirements, so workers never reach PyPI. Output goes by streaming inserts.
6. **The tracking subscription's permissions are a custom role of exactly those three,** bound
   to the worker only in a window. Compute Engine's API is enabled only after
   `compute.skipDefaultNetworkCreation` is enforced on the project, so no `default` network with
   internet-open firewall rules ever exists. Dataflow's and Compute Engine's service agents are
   named in `iam.managed.allowedPolicyMembers`, as Pub/Sub's and Cloud Storage's were.

## Alternatives considered

- **A Google-provided template (Pub/Sub to BigQuery).** Configuration, not Beam: it shows Dataflow
  can be deployed, which is what D3 said wasn't worth showing.
- **Reimplementing Spark's watermark in Beam** (a stateful DoFn on one key keeping "max event time
  minus 10 minutes", with micro-batch-like judgement). It would reproduce Spark's split only by
  rebuilding Spark's micro-batches, which Beam doesn't have, and would hide Beam's own model,
  the thing the slice is for.
- **Publish time as event time** (no attribute). Every replayed event would be late, and beyond
  any sensible allowed lateness; the windows would be Pub/Sub's arrival minutes, not spend minutes.
- **Comparing with Spark's table only.** It can't cover the windows Spark left open, or windows of
  earlier days that the day's late landing rows fall into (they also hold other landing days'
  events). **Landing only** would not compare with Spark's output at all. Both, each where it
  applies.
- **Storage Write API** for exactly-once into BigQuery. In Python it is a cross-language transform
  run through a Java expansion service: Java and a jar at launch, for a sink whose duplicates the
  check already reports.
- **A Flex Template or a custom container.** The right packaging for a job launched by others or
  on a schedule; for one hand-launched run, a wheel on Google's container is enough and needs no
  registry.
- **Cloud NAT** so workers can pip-install. It bills by the hour and opens egress; a wheel with no
  requirements needs neither.
- **The tracking subscription's permissions always granted.** Between windows nothing needs them,
  and project-wide consume reaches Snowflake's notification subscription.

## Production answer

Dataflow belongs in the path when events need transforming in flight at volume (ADR 0050). Then:
a Flex Template in Artifact Registry, built by CI and launched by the orchestrator; Streaming
Engine with autoscaling; the Storage Write API at exactly-once; a bounded allowed lateness
(days, sized to the data's real lateness: about five days here, ADR 0008) with a side output and
an alert for anything later; dead-lettering of undecodable messages to a topic rather than a
counter; and a per-key watermark hold or `id_label` dedup if the publisher can repeat messages.

## Consequences

- One more producer attribute, `event_time`, on every Pub/Sub message from slice 5 on; earlier
  messages don't have it, and nothing before slice 5 reads it.
- The slice's cost is the window's hours (`docs/cost.md` 3c), and nothing between windows: the
  network, subscription, table and bucket bill nothing idle (the bucket's files are deleted
  after 7 days; the subscription's unacked backlog is free and expires after 7 days).
- `lhs-transactions-beam` fills with any replay while no job runs; the script seeks it to the
  present before a job, so a job reads only its window's day.
- The output's on-time/late split is the engine's and the arrival order's, so it is reported, not
  promised: an interviewer's "why do the late counts differ from Spark's?" has a sourced answer.
- Closing a window is an apply, like ADR 0029's; the script reminds, and the runbook says so.

## As run (2026-12-18)

- The first job failed on capacity, not design: no `n1-standard-1` in us-west1-b, Dataflow
  retried that zone only, then failed the job. The script now waits for a worker VM before it
  calls a job running, takes a zone (`BEAM_ZONE`), and can relaunch without seeking away a day
  already replayed (`BEAM_KEEP_BACKLOG=1`), since a day is replayed once (ADR 0052).
- The relaunch read that backlog, which its tracking subscription never saw, so every pane was
  late: the split really is the engine's (and the start's), and comparing totals was the right
  call. The drain added one empty pane per window; totals unchanged.
- `gcp beam-check` passed: 1,658 keys equal to landing, 1,628 closed windows equal to Spark's
  table. Cost about $0.075, nearly all of it the worker waiting to be drained
  (`docs/cost.md` 3c).
