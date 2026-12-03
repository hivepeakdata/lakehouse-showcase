"""The code package's rules (D4, D8, ADR 0023) against a stubbed S3: no network."""

from __future__ import annotations

import datetime as dt

import boto3
import pytest
from airflow.exceptions import AirflowSkipException
from botocore.stub import ANY, Stubber

from lhs_airflow import tasks

BUCKET, PREFIX = "lhs-000000000000-ops", "airflow"
TODAY = dt.date(2026, 11, 17)


@pytest.fixture
def s3(monkeypatch):
    client = boto3.client("s3", region_name="us-west-2")
    stub = Stubber(client)
    monkeypatch.setattr(tasks, "_s3", lambda: client)
    monkeypatch.setattr(tasks, "_today", lambda: TODAY)
    with stub:
        yield stub
    stub.assert_no_pending_responses()


def listing(stub, prefix, keys):
    stub.add_response(
        "list_objects_v2",
        {"Contents": [{"Key": k} for k in keys], "KeyCount": len(keys), "IsTruncated": False},
        {"Bucket": BUCKET, "Prefix": prefix, **({"MaxKeys": 1} if "backfill" in prefix else {})},
    )


def done(*days):
    return [f"{PREFIX}/done/{d}" for d in days]


# --- next_day: the pure rule ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("latest", "expected"),
    [
        (dt.date(2026, 11, 13), dt.date(2026, 11, 14)),  # behind: the next day
        (dt.date(2026, 11, 15), dt.date(2026, 11, 16)),  # D = yesterday: still processed
        (dt.date(2026, 11, 16), None),  # D = today, not over yet
        (dt.date(2026, 11, 20), None),  # markers ahead of the clock
    ],
)
def test_next_day_caps_at_yesterday(latest, expected):
    result = tasks.next_day(latest, TODAY, backfilling=False)
    if expected is None:
        assert isinstance(result, str) and "caught up" in result
    else:
        assert result == expected


def test_next_day_skips_without_markers_and_while_backfilling():
    assert "lhs_backfill first" in tasks.next_day(None, TODAY, backfilling=False)
    assert "backfill-running" in tasks.next_day(dt.date(2026, 11, 1), TODAY, backfilling=True)


# --- resolve_day ---------------------------------------------------------------------------------


def test_resolve_day_takes_the_day_after_the_latest_marker(s3):
    # Unordered keys and a stray non-day key: the latest *day* wins.
    listing(s3, f"{PREFIX}/done/", done("2026-11-13", "2026-11-11") + [f"{PREFIX}/done/notes"])
    listing(s3, f"{PREFIX}/backfill-running", [])
    assert tasks.resolve_day(BUCKET, PREFIX) == "2026-11-14"


def test_resolve_day_skips_when_caught_up(s3):
    listing(s3, f"{PREFIX}/done/", done("2026-11-16"))
    listing(s3, f"{PREFIX}/backfill-running", [])
    with pytest.raises(AirflowSkipException, match="caught up"):
        tasks.resolve_day(BUCKET, PREFIX)


def test_resolve_day_skips_while_a_backfill_runs(s3):
    listing(s3, f"{PREFIX}/done/", done("2026-11-10"))
    listing(s3, f"{PREFIX}/backfill-running", [f"{PREFIX}/backfill-running"])
    with pytest.raises(AirflowSkipException, match="backfill-running"):
        tasks.resolve_day(BUCKET, PREFIX)


def test_resolve_day_skips_on_an_empty_stack(s3):
    listing(s3, f"{PREFIX}/done/", [])
    listing(s3, f"{PREFIX}/backfill-running", [])
    with pytest.raises(AirflowSkipException, match="lhs_backfill first"):
        tasks.resolve_day(BUCKET, PREFIX)


# --- mark_done -----------------------------------------------------------------------------------


def test_mark_done_writes_the_marker_and_logs_the_metric_line(s3, capsys):
    s3.add_response(
        "put_object",
        {},
        {"Bucket": BUCKET, "Key": f"{PREFIX}/done/2026-11-14", "Body": b"manual__run"},
    )
    tasks.mark_done(BUCKET, PREFIX, "2026-11-14", run_id="manual__run")
    assert f"{tasks.DONE_EVENT} day=2026-11-14" in capsys.readouterr().out.splitlines()


def test_mark_done_refuses_a_non_day():
    with pytest.raises(ValueError, match="not a day"):
        tasks.mark_done(BUCKET, PREFIX, "None")


# --- maintenance gates (D8) ----------------------------------------------------------------------


def test_dbt_maintenance_runs_on_sundays_only():
    tasks.maintenance_due("dbt", "2026-11-15")  # a Sunday: passes
    with pytest.raises(AirflowSkipException):
        tasks.maintenance_due("dbt", "2026-11-16")


def test_bronze_maintenance_runs_on_the_first_only():
    tasks.maintenance_due("bronze", "2026-12-01")
    with pytest.raises(AirflowSkipException):
        tasks.maintenance_due("bronze", "2026-11-15")


def test_maintenance_gate_rejects_unknown_kinds():
    with pytest.raises(ValueError):
        tasks.maintenance_due("athena", "2026-11-15")


# --- lhs_backfill's markers ----------------------------------------------------------------------


def test_start_backfill_sets_the_marker_and_returns_as_of(s3):
    s3.add_response(
        "put_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/backfill-running", "Body": ANY}
    )
    assert tasks.start_backfill(BUCKET, PREFIX, "2026-11-11", "0.1") == "2026-11-11"


def test_start_backfill_defaults_to_yesterday(s3):
    s3.add_response(
        "put_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/backfill-running", "Body": ANY}
    )
    assert tasks.start_backfill(BUCKET, PREFIX, "", "0.1") == "2026-11-16"


@pytest.mark.parametrize(
    ("as_of", "scale", "match"),
    [("2026-11-17", "0.1", "after yesterday"), ("2026-11-11", "0", "scale"), ("x", "0.1", "day")],
)
def test_start_backfill_rejects_bad_parameters_before_writing(s3, as_of, scale, match):
    with pytest.raises(ValueError, match=match):
        tasks.start_backfill(BUCKET, PREFIX, as_of, scale)


def test_finish_backfill_replaces_the_markers_then_clears_the_backfill_marker(s3, capsys):
    listing(s3, f"{PREFIX}/done/", done("2026-11-03", "2026-11-04"))
    for d in ("2026-11-03", "2026-11-04"):
        s3.add_response("delete_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/done/{d}"})
    s3.add_response(
        "put_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/done/2026-11-11", "Body": ANY}
    )
    s3.add_response("delete_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/backfill-running"})
    tasks.finish_backfill(BUCKET, PREFIX, "2026-11-11")
    assert f"{tasks.DONE_EVENT} day=2026-11-11" in capsys.readouterr().out


# --- lhs_stream_window (streaming slice 4) -------------------------------------------------------

D = dt.date


def streamed(*days):
    return [f"{PREFIX}/streamed/{d}" for d in days]


@pytest.mark.parametrize(
    ("first", "last", "expected"),
    [
        (None, None, (D(2026, 12, 3), D(2026, 12, 4))),  # after the latest streamed, to done
        (D(2026, 12, 4), None, (D(2026, 12, 4), D(2026, 12, 4))),  # a gap is allowed
        (None, D(2026, 12, 3), (D(2026, 12, 3), D(2026, 12, 3))),
    ],
)
def test_stream_range_runs_after_the_streamed_days_up_to_the_done_ones(first, last, expected):
    got = tasks.stream_range(first, last, [D(2026, 12, 1), D(2026, 12, 2)], [D(2026, 12, 4)], 288)
    assert got == expected


@pytest.mark.parametrize(
    ("first", "last", "streamed_days", "done_days", "speed", "match"),
    [
        (D(2026, 12, 2), None, [D(2026, 12, 2)], [D(2026, 12, 4)], 1440, "not after the latest"),
        (None, D(2026, 12, 5), [D(2026, 12, 2)], [D(2026, 12, 4)], 1440, "not in bronze"),
        (None, None, [D(2026, 12, 4)], [D(2026, 12, 4)], 1440, "nothing to replay"),
        (None, None, [], [D(2026, 12, 4)], 1440, "give the first day"),
        (D(2026, 12, 3), None, [], [], 1440, "no done/ marker"),
        (D(2026, 10, 1), None, [], [D(2026, 12, 4)], 1440, "take 65 min"),  # 65 days
        (D(2026, 12, 3), None, [], [D(2026, 12, 4)], -1, "speed"),
    ],
)
def test_stream_range_refuses(first, last, streamed_days, done_days, speed, match):
    with pytest.raises(ValueError, match=match):
        tasks.stream_range(first, last, streamed_days, done_days, speed)


def test_stream_range_at_full_speed_has_no_time_limit():
    assert tasks.stream_range(D(2026, 1, 1), None, [], [D(2026, 12, 4)], 0)[0] == D(2026, 1, 1)


def test_resolve_stream_days_reads_both_kinds_of_marker(s3):
    listing(s3, f"{PREFIX}/streamed/", streamed("2026-12-02", "2026-11-30"))
    listing(s3, f"{PREFIX}/done/", done("2026-12-04", "2026-12-03"))
    got = tasks.resolve_stream_days(BUCKET, PREFIX, speed="288")
    assert got == {"first": "2026-12-03", "last": "2026-12-04"}


def test_resolve_stream_days_rejects_a_bad_speed(s3):
    listing(s3, f"{PREFIX}/streamed/", [])
    listing(s3, f"{PREFIX}/done/", done("2026-12-04"))
    with pytest.raises(ValueError, match="speed"):
        tasks.resolve_stream_days(BUCKET, PREFIX, first="2026-12-03", speed="fast")


def test_mark_streamed_writes_a_marker_per_day(s3):
    for d in ("2026-12-03", "2026-12-04"):
        s3.add_response(
            "put_object", {}, {"Bucket": BUCKET, "Key": f"{PREFIX}/streamed/{d}", "Body": b"r"}
        )
    tasks.mark_streamed(BUCKET, PREFIX, "2026-12-03", "2026-12-04", run_id="r")
