# ADR 0055: A cross-cloud freshness function with no key on any cloud

- Status: Accepted, 2026-12-16 (phase 5 slice 4, optional; D7's last bullet). The owner chose
  the definition of "fresh", the hourly schedule, the drill and the trial-end cutoff on
  2026-12-16.
- Date: 2026-12-16

## Context

Phase 5 lands the same events on two clouds (ADR 0050), and phases 1-4 process them on a third.
Each cloud watches itself: the batch pipeline's freshness alarm on AWS, the stall and
dead-letter alerts on GCP (ADR 0054). Nothing watches whether the clouds agree, and ADR 0054
states one gap outright: a file Snowpipe refuses raises no alert.

D7 planned a function for this, built only if both its identity checks passed: AWS accepting a
Google service account's ID token, and Snowflake's workload identity federation for Google
service accounts. Both passed (phase 5 design, "As built: slice 4"). Writing it raised three
more questions.

- **What "fresh" can mean here.** AWS's `done/<D>` markers move with the daily batch pipeline,
  unscheduled since 2026-12-09, so its newest is 2026-12-08. BigQuery and Snowflake hold only
  the days replayed through Pub/Sub: 2026-11-04 in BigQuery only (replayed before Snowflake's
  path existed) and 2026-11-05 in both. So "the newest day on each cloud" would never agree, and
  the alert would never close.
- **What a run costs.** The repo assumed every Snowflake query resumes an X-Small warehouse and
  bills a minute. Measuring it showed `LHS_WH` is an adaptive warehouse, billed per query
  (`docs/cost.md` 3c, "Correction").
- **What happens when the Snowflake trial ends** (about 2027-01-08, or earlier at $400).

## Decision

1. **A Cloud Run function** (2nd gen, Python 3.12), `lhs-freshness`, called **hourly at :17
   UTC** by Cloud Scheduler with an OIDC token for its own invoker account. It is never public.
   It's the one job in phase 5 that no managed service does, which is why it is code (D3).
2. **"Fresh" means per-day agreement on what was replayed:**
   - replayed days are the landing days in either warehouse, with probe messages excluded
     (their `probe` attribute);
   - a day is judged only once it has **settled**, when its newest publish time on either side
     is 30 minutes old, so a run during a replay or Snowpipe's few minutes of lag sees nothing;
   - for every settled day, **BigQuery and Snowflake hold the same number of distinct messages**
     (`replay_id` with `_event_seq`, else `message_id`: `gcp check`'s identity, so a duplicate
     delivery doesn't count twice). This also turns a file Snowpipe refused into an alert,
     closing ADR 0054's gap. 2026-11-04 is exempt from this comparison;
   - **AWS has finished the day:** its newest `done/` marker is on or after it. The markers are a
     watermark (ADR 0023), so the newest covers every earlier day; requiring a marker per day
     would fail on 2026-11-05, which a backfill covered without its own marker.
   A run is `fresh`, `stale`, or `error` when a cloud couldn't be read. An unread cloud is never
   counted as fresh.
3. **No key on any cloud.** One runtime identity, the service account `lhs-freshness`:
   - **GCP:** BigQuery Data Viewer on `lhs_gcp` and Job User, like `lhs-check`. Google mints its
     tokens; the org policy refuses keys (ADR 0049).
   - **AWS:** the role `lhs-freshness` trusts the principal `accounts.google.com`, with
     `accounts.google.com:sub` and `:aud` (the token's `azp`) equal to the service account's
     numeric unique id, and `:oaud` (the token's `aud`) equal to our audience,
     `lhs-freshness-aws`. The function fetches that token from Cloud Run's metadata server and
     calls STS `AssumeRoleWithWebIdentity`, unsigned. The role may only `s3:ListBucket` the ops
     bucket under `airflow/done/`. It doesn't read the markers' contents: the key is the day.
   - **Snowflake:** the service user `LHS_FRESHNESS`, `TYPE = SERVICE`, `WORKLOAD_IDENTITY =
     (TYPE = GCP, SUBJECT = <the same unique id>)`, no password or key pair. Its role
     `LHS_FRESHNESS` may read `LHS_GCP.RAW.TRANSACTIONS` and use `LHS_WH`, nothing else. It is
     created from `snowflake/sql/40_freshness.sql` by `sf setup freshness` (ADR 0047's rule).
     The connector fetches its own token for audience `snowflakecomputing.com`.
   Separate keyless accounts build the function (`lhs-freshness-build`: read the source bucket,
   push to one Artifact Registry repository, write logs) and invoke it
   (`lhs-freshness-invoker`: `run.invoker` on this function only).
4. **The alert is a log-based metric**, `lhs_freshness_runs`, counting the function's one
   structured log line per run by `status`. One policy, **"lhs: clouds disagree (freshness)"**,
   uses slice 3's email channel. It has two conditions: a run that isn't fresh within the last
   65 minutes, and no run at all for 3 hours. It emails when an incident opens and when it
   closes.
5. **The trial's end is a date, `snowflake_until`** (default 2027-01-08). After it, the function
   never connects to Snowflake and compares BigQuery with AWS only, logging Snowflake as
   `retired`. Before it, an unreachable Snowflake is an `error` and alerts. If the $400 runs out
   first, the alert's text and the runbook say to set `snowflake_until` to that day.
6. **`freshness_paused`** pauses the schedule and disables the policy: for building it in steps,
   and while the lakehouse root is destroyed (ADR 0012), when AWS would be unreadable every
   hour.
7. **The code lives in `gcp/freshness/`** (`main.py` with its clients, `freshness.py` with the
   rules, `requirements.txt` pinned to `gcp/uv.lock`'s versions), not in the `lhs_gcp` package.
   Terraform zips that folder, so the deployed function carries three clients and none of the
   simulator that `lhs_gcp` depends on. `gcp/tests/test_freshness.py` tests it with fake
   clients, with no network and no credentials, and CI runs those tests with the rest of `gcp/`.

## Alternatives considered

- **Newest day per cloud** (D7 as first written): disagrees permanently here, so the alert would
  always be open and mean nothing. **Presence per day** (any rows): misses a partial day, the
  very case nothing else alerts on.
- **Comparing row data, as `gcp check` does:** reads every row on both sides every hour. The
  check exists for that and runs after a replay. A count of distinct messages is enough to
  notice, and `gcp check` says what differs.
- **A Snowflake key pair in Secret Manager:** D2's fallback. It's a key, it needs rotating, and
  workload identity federation made it unnecessary.
- **An AWS IAM OIDC provider for `accounts.google.com`:** AWS federates with Google natively, so
  there is nothing to create. A provider resource would add a thumbprint and a client-id list
  for no gain.
- **Pinning only `sub`:** names the account, but any token it minted, for any audience, would
  assume the role. Pinning `oaud` keeps the Snowflake token and the AWS token apart.
- **A custom metric written by the function** (`monitoring.timeSeries.create`): one more
  permission and client for what a log line already says. **Alerting on Cloud Run's 5xx
  count:** sees crashes, not a stale verdict.
- **A daily or 6-hourly schedule:** cheaper by fractions of a cent, but slower than a demo
  allows. An hour is the batch pipeline's own grain, and a run costs almost nothing (below).
- **Alerting once when Snowflake goes unreachable, then waiting for the owner:** one email, but
  the incident stays open indefinitely. The date says in code when Snowflake stops counting.
- **A Cloud Run job:** an equal fit for a run-to-completion check, which Scheduler starts
  through the Run Admin API. The function won because it builds from source with no Dockerfile
  and can be called by hand with one `curl`. **Cloud Workflows:** can call BigQuery and STS over
  HTTP, but not the Snowflake connector's federation.

## Production answer

The same identities: workload identity federation is how a GCP workload should reach AWS and
Snowflake. In production the check would be part of the observability stack, not a function:
data-freshness SLOs per table in a data observability tool or dbt source freshness on each
warehouse, with this cross-system comparison as one of them. Snowpipe's own error
notifications (ADR 0054's production answer) would replace the count comparison as the alert
for a refused file. The count would stay as a reconciliation.

## Consequences

- The interview story holds end to end: **no key on AWS, GCP or Snowflake.** Two clouds trust
  Google's signature on one service account's identity, by its unique id.
- ADR 0054's gap closes, an hour late: a file Snowpipe refuses now shows as a count difference
  on its day once the day settles.
- Cost (measured in `docs/cost.md` 3c): Google's side is inside the free tiers (Cloud Run,
  Scheduler's three free jobs, Logging, Monitoring until 2027-09-01). Snowflake's is one small
  query an hour on the adaptive warehouse, and the result cache can answer repeats over an
  unchanged table.
- The function depends on the lakehouse root (ADR 0012): destroying it makes AWS unreadable, so
  pause the function first.
- A day replayed to GCP beyond AWS's newest marker is stale by this definition. While
  `lhs_daily` stays unscheduled, replays must use days on or before 2026-12-08.
