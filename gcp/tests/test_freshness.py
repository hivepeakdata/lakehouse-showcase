"""The freshness function (slice 4, ADR 0055) with fake clients: no network, no credentials."""

from __future__ import annotations

import json
import sys
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest

FUNCTION_DIR = Path(__file__).resolve().parents[1] / "freshness"
sys.path.insert(0, str(FUNCTION_DIR))

import main  # noqa: E402

import freshness as fr  # noqa: E402

NOW = datetime(2026, 12, 16, 23, 0)
OLD = NOW - timedelta(hours=2)
D4, D5, D6 = date(2026, 11, 4), date(2026, 11, 5), date(2026, 11, 6)
EXEMPT = {D4}


def src(name: str, data) -> fr.Source:
    return fr.Source(name, data=data)


TODAY_BQ = {D4: fr.DayStat(2225, OLD), D5: fr.DayStat(2438, OLD)}
TODAY_SF = {D5: fr.DayStat(2438, OLD)}


def test_todays_state_is_fresh():
    """2026-12-16 as it is: 11-04 in BigQuery only (exempt), 11-05 in both, AWS at 12-08."""
    r = fr.evaluate(
        NOW,
        src("bigquery", TODAY_BQ),
        src("snowflake", TODAY_SF),
        src("aws", date(2026, 12, 8)),
        EXEMPT,
    )
    assert r.status == fr.FRESH, r.problems
    assert r.checked == ["2026-11-04", "2026-11-05"]
    assert r.exempt == ["2026-11-04"]


def test_snowflake_held_back_is_stale():
    """The drill: 11-06 reached BigQuery and not Snowflake."""
    bq = {**TODAY_BQ, D6: fr.DayStat(2300, OLD)}
    r = fr.evaluate(
        NOW, src("bigquery", bq), src("snowflake", TODAY_SF), src("aws", date(2026, 12, 8)), EXEMPT
    )
    assert r.status == fr.STALE
    assert r.problems == ["2026-11-06: bigquery 2,300 messages, snowflake 0"]


def test_a_refused_file_shows_as_a_count_difference():
    sf = {D5: fr.DayStat(2100, OLD)}
    r = fr.evaluate(
        NOW, src("bigquery", TODAY_BQ), src("snowflake", sf), src("aws", date(2026, 12, 8)), EXEMPT
    )
    assert r.status == fr.STALE
    assert "2026-11-05: bigquery 2,438 messages, snowflake 2,100" in r.problems


def test_a_day_still_settling_is_not_judged():
    recent = NOW - timedelta(minutes=5)
    bq = {**TODAY_BQ, D6: fr.DayStat(2300, recent)}
    r = fr.evaluate(
        NOW, src("bigquery", bq), src("snowflake", TODAY_SF), src("aws", date(2026, 12, 8)), EXEMPT
    )
    assert r.status == fr.FRESH
    assert r.settling == ["2026-11-06"]


def test_settling_uses_the_newest_publish_on_either_side():
    """Snowflake's copy of the day loaded just now: the day settles from that, not BigQuery's."""
    bq = {**TODAY_BQ, D6: fr.DayStat(2300, OLD)}
    sf = {**TODAY_SF, D6: fr.DayStat(10, NOW - timedelta(minutes=1))}
    r = fr.evaluate(
        NOW, src("bigquery", bq), src("snowflake", sf), src("aws", date(2026, 12, 8)), EXEMPT
    )
    assert r.settling == ["2026-11-06"] and r.status == fr.FRESH


def test_aws_behind_a_replayed_day_is_stale():
    r = fr.evaluate(
        NOW,
        src("bigquery", TODAY_BQ),
        src("snowflake", TODAY_SF),
        src("aws", date(2026, 11, 4)),
        EXEMPT,
    )
    assert r.status == fr.STALE
    assert r.problems == ["2026-11-05: AWS has not finished it (newest done/ marker 2026-11-04)"]


def test_no_aws_marker_at_all_is_stale():
    r = fr.evaluate(
        NOW, src("bigquery", TODAY_BQ), src("snowflake", TODAY_SF), src("aws", None), EXEMPT
    )
    assert r.status == fr.STALE and len(r.problems) == 2


def test_an_unreadable_cloud_is_an_error_not_fresh():
    r = fr.evaluate(
        NOW,
        src("bigquery", TODAY_BQ),
        fr.Source("snowflake", error="DatabaseError: account suspended"),
        src("aws", date(2026, 12, 8)),
        EXEMPT,
    )
    assert r.status == fr.ERROR
    assert r.problems == ["snowflake unreadable: DatabaseError: account suspended"]


def test_retired_snowflake_compares_bigquery_and_aws_only():
    bq = {**TODAY_BQ, D6: fr.DayStat(2300, OLD)}
    r = fr.evaluate(
        NOW,
        src("bigquery", bq),
        fr.Source("snowflake", retired=True),
        src("aws", date(2026, 12, 8)),
        EXEMPT,
    )
    assert r.status == fr.FRESH and r.snowflake == "retired"
    assert "retired" in r.summary()


def test_nothing_replayed_is_fresh():
    r = fr.evaluate(NOW, src("bigquery", {}), src("snowflake", {}), src("aws", None), set())
    assert r.status == fr.FRESH and r.checked == []


def test_retirement_starts_the_day_after_until():
    until = date(2027, 1, 8)
    assert not fr.snowflake_retired(date(2027, 1, 8), until)
    assert fr.snowflake_retired(date(2027, 1, 9), until)
    assert not fr.snowflake_retired(date(2030, 1, 1), None)


def test_newest_done_reads_markers_only():
    keys = ["airflow/done/2026-12-06", "airflow/done/2026-12-08", "airflow/done/", "airflow/done/x"]
    assert fr.newest_done(keys) == date(2026, 12, 8)
    assert fr.newest_done([]) is None


def test_to_days_normalises_aware_timestamps_to_utc():
    aware = datetime(2026, 12, 16, 13, 7, tzinfo=timezone(timedelta(hours=-8)))
    out = fr.to_days([(datetime(2026, 11, 5), 3, aware)])
    assert out == {D5: fr.DayStat(3, datetime(2026, 12, 16, 21, 7))}


def test_queries_are_constant_and_exclude_probes():
    """Snowflake reuses a cached result only for identical text: nothing may vary per run."""
    for sql in (fr.BIGQUERY_SQL, fr.SNOWFLAKE_SQL):
        assert "probe" in sql and "replay_id" in sql and "_event_seq" in sql
        for varying in ("CURRENT_", "NOW(", "%S", "@", "RANDOM", "UUID"):
            assert varying not in sql.upper()


# --- main: the readers and the run, with fake clients ----------------------------------------


class FakeBQ:
    def __init__(self, rows):
        self.rows, self.sql = rows, None

    def query(self, sql):
        self.sql = sql
        return self

    def result(self):
        return self.rows


class FakeCursor:
    def __init__(self, rows, log):
        self.rows, self.log = rows, log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql):
        self.log.append(sql)

    def fetchall(self):
        return self.rows


class FakeSF:
    def __init__(self, rows):
        self.rows, self.log, self.closed = rows, [], False

    def cursor(self):
        return FakeCursor(self.rows, self.log)

    def close(self):
        self.closed = True


class FakeS3:
    def __init__(self, keys):
        self.keys, self.asked = keys, None

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix):  # noqa: N803 (boto3's names)
        self.asked = (Bucket, Prefix)
        return [{"Contents": [{"Key": k} for k in self.keys]}, {}]


SETTINGS = main.env_settings(
    {
        "GCP_PROJECT": "p",
        "BQ_TABLE": "p.lhs_gcp.transactions_raw",
        "AWS_ROLE_ARN": "arn:aws:iam::111122223333:role/lhs-freshness",
        "AWS_AUDIENCE": "lhs-freshness",
        "AWS_OPS_BUCKET": "lhs-111122223333-ops",
        "SNOWFLAKE_ACCOUNT": "org-acct",
        "SNOWFLAKE_UNTIL": "2027-01-08",
        "EXEMPT_DAYS": "2026-11-04",
        "SETTLE_MINUTES": "30",
    }
)
OLD_AWARE = OLD.replace(tzinfo=UTC)


def fakes(sf_rows=None, keys=None, sf_error=None):
    bq = FakeBQ(
        [
            {"day": D4, "messages": 2225, "newest": OLD_AWARE},
            {"day": D5, "messages": 2438, "newest": OLD_AWARE},
        ]
    )
    sf = FakeSF(sf_rows if sf_rows is not None else [(D5, 2438, OLD)])
    s3 = FakeS3(keys if keys is not None else ["airflow/done/2026-12-08"])

    def snowflake():
        if sf_error:
            raise sf_error
        return sf

    return {"bigquery": lambda: bq, "s3": lambda: s3, "snowflake": snowflake}, bq, sf, s3


def test_settings_from_terraforms_environment():
    assert SETTINGS["exempt"] == {D4}
    assert SETTINGS["snowflake_until"] == date(2027, 1, 8)
    assert SETTINGS["settle"] == timedelta(minutes=30)


def test_run_reads_each_cloud_once_and_is_fresh():
    clients, bq, sf, s3 = fakes()
    r = main.run(SETTINGS, NOW, clients)
    assert r.status == fr.FRESH, r.problems
    assert "`p.lhs_gcp.transactions_raw`" in bq.sql
    assert sf.log == [fr.SNOWFLAKE_SQL] and sf.closed
    assert s3.asked == ("lhs-111122223333-ops", "airflow/done/")


def test_run_reports_a_failed_login_as_error():
    clients, *_ = fakes(sf_error=RuntimeError("250001: Could not connect"))
    r = main.run(SETTINGS, NOW, clients)
    assert r.status == fr.ERROR
    assert r.problems == ["snowflake unreadable: RuntimeError: 250001: Could not connect"]


def test_run_after_the_trial_never_calls_snowflake():
    clients, *_ = fakes(sf_error=AssertionError("must not be called"))
    r = main.run(SETTINGS, datetime(2027, 1, 9, 1, 0), clients)
    assert r.status == fr.FRESH and r.snowflake == "retired"


def test_check_logs_one_line_for_the_metric(monkeypatch, capsys):
    clients, *_ = fakes(sf_rows=[])  # Snowflake missing 11-05: stale
    real_run = main.run
    monkeypatch.setattr(main, "env_settings", lambda _e: SETTINGS)
    monkeypatch.setattr(main, "run", lambda s, _now: real_run(s, NOW, clients))
    _body, code = main.check()
    entry = json.loads(capsys.readouterr().out)
    assert code == 200 and entry["event"] == "lhs_freshness"
    assert entry["status"] == "stale" and entry["severity"] == "WARNING"
    assert entry["problems"] == ["2026-11-05: bigquery 2,438 messages, snowflake 0"]


@pytest.mark.parametrize("status,code", [(fr.ERROR, 500), (fr.FRESH, 200)])
def test_check_status_codes(monkeypatch, capsys, status, code):
    monkeypatch.setattr(main, "env_settings", lambda _e: SETTINGS)
    monkeypatch.setattr(main, "run", lambda s, now: fr.Report(status=status))
    assert main.check()[1] == code
    assert json.loads(capsys.readouterr().out)["status"] == status
