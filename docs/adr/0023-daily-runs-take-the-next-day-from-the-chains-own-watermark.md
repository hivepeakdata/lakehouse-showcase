# ADR 0023: Daily runs take the next day from the chain's own watermark, not the scheduler's date

- Status: Accepted (amends ADR 0007 decision 4: the rule stays, the mechanism changes)
- Date: 2026-11-16

## Context

ADR 0007 decision 4 makes catch-up the scheduler's job: `catchup=True`, `depends_on_past=True`
and `max_active_runs=1`, so missed days run in order, one run per day, and a failed day stops
the next. The simulator depends on this: `sim day D` refuses to run without the snapshot for
D−1, and keeps only the last 7 snapshots.

MWAA Serverless (ADR 0021) ignores `catchup`, `depends_on_past` and `wait_for_downstream`, and a
workflow's `start_date` must be in the future, so the schedule can't create runs for past days.
Using the logical date without catch-up would never redo a missed or failed day, and the
simulator would then refuse every later day: one failure would stop the pipeline for good
([Airflow design](../airflow-design.md), D4).

Every step is already idempotent per day: landing (ADR 0011), bronze (ADR 0014, with the commit
guard), silver and gold (silver-gold D9 and slice 6). And dbt already takes its own next day
from a watermark in the data (`_landing_date`, ADR 0016), not from a scheduler's state.

## Decision

1. **A marker per completed day.** After `reconcile` passes, a `mark_done` task writes
   `s3://lhs-<acct>-ops/airflow/done/<D>` and logs a `done` line that a metric filter on the
   workflow log group turns into a CloudWatch metric (Serverless tasks can't call
   `PutMetricData`; slice 1).
2. **Each run resolves its own day.** The first task, `resolve_day`, takes the latest marker L
   and processes D = L + 1 if D is at most yesterday in UTC; otherwise it raises Airflow's skip
   exception and the run ends with nothing to do. Later tasks read D by XCom. `lhs_daily` runs
   every 4 hours with `max_active_runs: 1`.
3. **A failed day stops the line, reconciliation included.** A day that fails any step, the
   truth tests among them, leaves no marker, so the next run redoes the same day, never D+1. A
   silver bug would compound daily, and reconciliation is the evidence the showcase rests on.
4. **"Yesterday" caps the pace at one simulated day per real day.** A backfill to the day before
   launch lines the simulated calendar up with the real one.
5. **The backfill is its own manual workflow,** `lhs_backfill` (parameters `scale` and `as_of`):
   it writes `ops/airflow/backfill-running`, runs the bulk backfill of each layer, reconciliation
   and both maintenances, writes `done/<as_of>` and removes the marker. `resolve_day` skips while
   that marker exists, and `lhs_daily` stays disabled (unscheduled: Terraform variable
   `daily_schedule` null, trigger mode `manual_only`) until the first backfill finishes. The
   history is one bulk run per layer, never thousands of workflow runs.

## Alternatives considered

- **Airflow-native catch-up (ADR 0007 as written).** Exactly right on provisioned MWAA or local
  Airflow, where reruns are "clear this run" in the UI; silently ignored on Serverless. It
  returns if ADR 0021's gate fails.
- **The logical date of a daily run, no catch-up.** Simplest, and a single failure stops the
  simulator for good until someone intervenes.
- **`mark_done` before `reconcile`.** Data keeps flowing when silver diverges from truth, and
  the divergence goes unnoticed until someone reads the alert.
- **The watermark in a database or a Serverless variable.** One more store to keep; S3 beside
  the simulator's own state needs nothing new, and goes with `destroy` and comes back with the
  backfill the same way that state does.

## Consequences

- ADR 0007's rule (in order, one day per run, stop on failure) holds on a scheduler that has no
  such feature, and would hold on any other: the state lives in the data's account, not in a
  scheduler.
- The next scheduled run is the outer retry: a transient AWS problem lasting hours heals without
  anyone acting, and the hiccup log records it. A day that fails reconciliation is retried every
  4 hours (about 15 task-minutes each) until fixed, and alerts each time.
- A run's identity is the day it resolved, not Airflow's logical date; the marker and the run's
  logs say which day.
- After a pause, runs catch up one day each (up to 6 a day). A run can't start the next one
  itself: Serverless refuses a second run while one is active rather than queueing it (slice 1),
  so a faster catch-up would need a shorter schedule instead.
- A day older than the 7 kept snapshots can't be rerun by deleting newer markers: `sim_run.sh`
  refuses, and a fresh backfill is the answer.
- No-op runs cost a 1-minute minimum each, about 5 cents a week.
