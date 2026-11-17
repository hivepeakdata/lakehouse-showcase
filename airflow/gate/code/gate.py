"""Callables for the slice 1 gate workflows (docs/airflow-design.md, slice 1).

Throwaway: they prove what lhs_daily's own tasks will rely on (S3 markers, a log-derived
metric, XCom, the skip exception, retries, timeouts) and are replaced by the real code package in
slice 3. boto3 only, which MWAA Serverless pre-installs.
"""

from __future__ import annotations

import datetime as dt
import time

import boto3
from airflow.exceptions import AirflowSkipException

FIRST_DAY = dt.date(2026, 11, 2)


def resolve(bucket: str, prefix: str, **context) -> str:
    """D4 in miniature: next day after the latest done/ marker; write its marker; log it."""
    s3 = boto3.client("s3")
    done = f"{prefix}/done/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=done)
    days = [
        dt.date.fromisoformat(obj["Key"][len(done) :])
        for page in pages
        for obj in page.get("Contents", [])
    ]
    day = max(days) + dt.timedelta(days=1) if days else FIRST_DAY
    run_id = context["run_id"]
    s3.put_object(Bucket=bucket, Key=f"{done}{day.isoformat()}", Body=run_id.encode())
    # Read it back, so the run shows read and write both work.
    body = s3.get_object(Bucket=bucket, Key=f"{done}{day.isoformat()}")["Body"].read().decode()
    print(f"found {len(days)} done markers; wrote and read back done/{day} = {body!r}")

    # Not cloudwatch:PutMetricData: Serverless Python tasks can't reach the metrics endpoint (the
    # call hangs until the task times out; slice 1 finding). The workflow log group carries this
    # line, and a log metric filter turns it into the lhs/pipeline metric.
    print(f"lhs_gate_done day={day.isoformat()}")
    return day.isoformat()


def skip(**_) -> None:
    raise AirflowSkipException("gate: nothing to do, skipping the rest of the run")


def report(**context) -> None:
    """Runs only if nothing upstream skipped it; the skip workflow expects it never runs."""
    print("report ran; upstream value:", context["ti"].xcom_pull(task_ids="resolve"))


def fail(**context) -> None:
    attempt = context["ti"].try_number
    print(f"gate: deliberate failure, attempt {attempt} at {dt.datetime.now(dt.UTC).isoformat()}")
    raise RuntimeError(f"deliberate failure (attempt {attempt})")


def sleep(seconds: int, **_) -> None:
    print(f"sleeping {seconds} s from {dt.datetime.now(dt.UTC).isoformat()}")
    time.sleep(int(seconds))
    print(f"woke at {dt.datetime.now(dt.UTC).isoformat()}")
