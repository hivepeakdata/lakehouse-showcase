"""The workflows' own tasks: the chain's watermark and the maintenance gates (ADR 0023, D4, D8),
and lhs_stream_window's day range (streaming design, slice 4).

Everything else in the workflows starts an ECS task or a Glue job; these run inside MWAA
Serverless, whose Python tasks reach S3 and CloudWatch Logs only, so they use boto3 and S3 alone
(pre-installed there). State is a set of markers under s3://<ops>/airflow/:

    done/<D>           the whole chain completed day D (written after reconcile passed)
    backfill-running   lhs_backfill is replacing the history; lhs_daily skips meanwhile
    streamed/<D>       lhs_stream_window replayed day D and `stream check` passed for it

Every task takes the bucket and the prefix from the workflow (Terraform renders them), and the
day by XCom from resolve_day or start_backfill.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import boto3
from airflow.exceptions import AirflowSkipException

DONE = "done/"
STREAMED = "streamed/"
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


def marker_days(s3: Any, bucket: str, prefix: str, kind: str = DONE) -> list[dt.date]:
    """Days with a marker of a kind (done/, streamed/), oldest first. Other keys are ignored."""
    folder = _key(prefix, kind)
    days = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=folder):
        for obj in page.get("Contents", []):
            try:
                days.append(dt.date.fromisoformat(obj["Key"][len(folder) :]))
            except ValueError:
                continue
    return sorted(days)


def done_days(s3: Any, bucket: str, prefix: str) -> list[dt.date]:
    """Days with a done/ marker, oldest first."""
    return marker_days(s3, bucket, prefix, DONE)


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


# --- lhs_stream_window (streaming slice 4) -------------------------------------------------------

# The replay must fit the stream task's execution_timeout (3600 s, Serverless's limit) with the
# job's start (about 2 min), the drain and --stop-when-idle (about 3 min) around it.
MAX_REPLAY_MINUTES = 45


def replay_minutes(days: int, speed: float) -> float:
    """Minutes `sim stream` takes for whole days at a speed (0 = as fast as it can)."""
    return 0.0 if speed == 0 else days * 24 * 60 / speed


def stream_range(
    first: dt.date | None,
    last: dt.date | None,
    streamed: list[dt.date],
    done: list[dt.date],
    speed: float,
) -> tuple[dt.date, dt.date]:
    """The days a window replays, or ValueError saying why not.

    The stream's watermark is never reset (ADR 0034), and a day streamed in two windows fails
    `stream check` (slice 3), so the range starts after the latest streamed day; `stream check`
    compares with bronze, so it ends at the latest done day at the latest.
    """
    if speed < 0:
        raise ValueError(f"speed must be 0 (as fast as possible) or more, not {speed}")
    if not done:
        raise ValueError("no done/ marker: no landing day has been through the batch chain yet")
    if first is None:
        if not streamed:
            raise ValueError("no streamed/ marker yet: give the first day (parameter first)")
        first = streamed[-1] + dt.timedelta(days=1)
    last = last or done[-1]
    if streamed and first <= streamed[-1]:
        raise ValueError(
            f"first {first} is not after the latest streamed day {streamed[-1]}: its events would "
            "all be late for the never-reset watermark (ADR 0034), and a day streamed twice fails "
            "stream check"
        )
    if last > done[-1]:
        raise ValueError(f"last {last} is after the latest done day {done[-1]}: not in bronze yet")
    if last < first:
        raise ValueError(f"nothing to replay: {first} to {last} is empty")
    n = (last - first).days + 1
    if replay_minutes(n, speed) > MAX_REPLAY_MINUTES:
        raise ValueError(
            f"{n} days at speed {speed} take {replay_minutes(n, speed):.0f} min to replay, more "
            f"than {MAX_REPLAY_MINUTES}: raise the speed or shorten the range"
        )
    return first, last


def _speed(value: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"speed must be a number, not {value!r}") from None


def resolve_stream_days(
    bucket: str, prefix: str, first: str = "", last: str = "", speed: str = "1440", **_: Any
) -> dict[str, str]:
    """First task of lhs_stream_window: the range to replay, by XCom ({"first", "last"}).

    first defaults to the day after the latest streamed/ marker, last to the latest done/ marker.
    """
    s3 = _s3()
    day_first, day_last = stream_range(
        _day(first) if first else None,
        _day(last) if last else None,
        marker_days(s3, bucket, prefix, STREAMED),
        marker_days(s3, bucket, prefix, DONE),
        _speed(speed),
    )
    print(f"resolve_stream_days: replaying {day_first} to {day_last} at speed {speed}")
    return {"first": day_first.isoformat(), "last": day_last.isoformat()}


def mark_streamed(bucket: str, prefix: str, first: str, last: str, run_id: str = "", **_: Any):
    """After `stream check` passed: streamed/<D> for every day of the range."""
    s3, day, end = _s3(), _day(first), _day(last)
    while day <= end:
        s3.put_object(
            Bucket=bucket, Key=_key(prefix, STREAMED + day.isoformat()), Body=run_id.encode()
        )
        print(f"mark_streamed: streamed/{day} written")
        day += dt.timedelta(days=1)
