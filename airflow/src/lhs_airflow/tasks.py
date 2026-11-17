"""The workflows' own tasks: the chain's watermark and the maintenance gates (ADR 0023, D4, D8).

Everything else in lhs_daily and lhs_backfill starts an ECS task or a Glue job; these run inside
MWAA Serverless, whose Python tasks reach S3 and CloudWatch Logs only, so they use boto3 and S3
alone (pre-installed there). State is a set of markers under s3://<ops>/airflow/:

    done/<D>           the whole chain completed day D (written after reconcile passed)
    backfill-running   lhs_backfill is replacing the history; lhs_daily skips meanwhile

Every task takes the bucket and the prefix from the workflow (Terraform renders them), and the
day by XCom from resolve_day or start_backfill.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import boto3
from airflow.exceptions import AirflowSkipException

DONE = "done/"
BACKFILL_RUNNING = "backfill-running"

# The line mark_done and finish_backfill log for a completed day. A metric filter on the workflow
# log group counts it (lhs/pipeline DaysDone), and the freshness alarm watches that metric:
# Serverless tasks can't call PutMetricData (slice 1). Keep in step with workflows.tf.
DONE_EVENT = "lhs_day_done"


def _s3() -> Any:
    return boto3.client("s3")


def _today() -> dt.date:
    """Today in UTC (a function, so tests can fix it)."""
    return dt.datetime.now(dt.UTC).date()


def _key(prefix: str, name: str) -> str:
    return f"{prefix.rstrip('/')}/{name}"


def _day(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError(f"not a day (YYYY-MM-DD): {value!r}") from None


def done_days(s3: Any, bucket: str, prefix: str) -> list[dt.date]:
    """Days with a done/ marker, oldest first. Keys that aren't days are ignored."""
    done = _key(prefix, DONE)
    days = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=done):
        for obj in page.get("Contents", []):
            try:
                days.append(dt.date.fromisoformat(obj["Key"][len(done) :]))
            except ValueError:
                continue
    return sorted(days)


def backfill_running(s3: Any, bucket: str, prefix: str) -> bool:
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=_key(prefix, BACKFILL_RUNNING), MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def next_day(latest: dt.date | None, today: dt.date, backfilling: bool) -> dt.date | str:
    """D4's rule: the day after the latest completed one, if at most yesterday (UTC).

    Returns the day, or the reason there is nothing to do.
    """
    if backfilling:
        return f"{BACKFILL_RUNNING} marker present: lhs_backfill is replacing the history"
    if latest is None:
        return "no done/ marker yet: run lhs_backfill first"
    day = latest + dt.timedelta(days=1)
    if day >= today:
        return f"caught up: latest done day is {latest}, and {day} isn't over yet (UTC)"
    return day


def resolve_day(bucket: str, prefix: str, **_: Any) -> str:
    """First task of lhs_daily: the day this run processes, by XCom, or skip the whole run."""
    s3 = _s3()
    days = done_days(s3, bucket, prefix)
    latest = days[-1] if days else None
    result = next_day(latest, _today(), backfill_running(s3, bucket, prefix))
    if isinstance(result, str):
        print(f"resolve_day: nothing to do: {result}")
        # The default all_success rule skips every downstream task; the run ends as succeeded.
        raise AirflowSkipException(result)
    print(f"resolve_day: latest done day {latest}; this run processes {result}")
    return result.isoformat()


def _write_done(s3: Any, bucket: str, prefix: str, day: dt.date, run_id: str) -> None:
    s3.put_object(Bucket=bucket, Key=_key(prefix, DONE + day.isoformat()), Body=run_id.encode())
    # Parsed by the metric filter: keep the format in step with workflows.tf.
    print(f"{DONE_EVENT} day={day.isoformat()}")


def mark_done(bucket: str, prefix: str, day: str, run_id: str = "", **_: Any) -> None:
    """After reconcile passed: the chain completed day D (ADR 0023, decision 1)."""
    _write_done(_s3(), bucket, prefix, _day(day), run_id)


def maintenance_due(kind: str, day: str, **_: Any) -> None:
    """D8's gates, after mark_done: dbt maintenance on Sundays, bronze on the 1st of a month.

    Passes when due; otherwise skips, which skips the maintenance task behind it.
    """
    d = _day(day)
    if kind == "dbt":
        due, rule = d.weekday() == 6, "a Sunday"
    elif kind == "bronze":
        due, rule = d.day == 1, "the 1st of a month"
    else:
        raise ValueError(f"unknown maintenance kind {kind!r}")
    if not due:
        raise AirflowSkipException(f"{kind} maintenance: {d} isn't {rule}")
    print(f"{kind} maintenance: {d} is {rule}, running it")


def start_backfill(bucket: str, prefix: str, as_of: str, scale: str, run_id: str = "", **_: Any):
    """First task of lhs_backfill: check the parameters, then set the backfill-running marker.

    as_of defaults to yesterday (UTC), and can't be later: lhs_daily's next day must not have
    started yet. Returns as_of by XCom.
    """
    yesterday = _today() - dt.timedelta(days=1)
    day = _day(as_of) if as_of else yesterday
    if day > yesterday:
        raise ValueError(f"as_of {day} is after yesterday ({yesterday}, UTC)")
    try:
        if float(scale) <= 0:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError(f"scale must be a positive number, not {scale!r}") from None
    _s3().put_object(
        Bucket=bucket,
        Key=_key(prefix, BACKFILL_RUNNING),
        Body=f"run_id={run_id} as_of={day} scale={scale}".encode(),
    )
    print(f"start_backfill: {BACKFILL_RUNNING} set; history to {day} at scale {scale}")
    return day.isoformat()


def finish_backfill(bucket: str, prefix: str, as_of: str, run_id: str = "", **_: Any) -> None:
    """Last task of lhs_backfill: the new history ends at as_of.

    Earlier done/ markers belong to the replaced history, so they go; then done/<as_of>, and only
    then the backfill-running marker is removed, so lhs_daily resumes at as_of + 1.
    """
    s3 = _s3()
    day = _day(as_of)
    for old in done_days(s3, bucket, prefix):
        s3.delete_object(Bucket=bucket, Key=_key(prefix, DONE + old.isoformat()))
    _write_done(s3, bucket, prefix, day, run_id)
    s3.delete_object(Bucket=bucket, Key=_key(prefix, BACKFILL_RUNNING))
    print(f"finish_backfill: done/{day} written, {BACKFILL_RUNNING} removed")
