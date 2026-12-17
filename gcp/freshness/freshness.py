"""The cross-cloud freshness check's logic (phase 5 slice 4, ADR 0055): plain Python, no clients.

What "fresh" means (decided by the owner 2026-12-16, phase 5 design "As built: slice 4"):

- **Replayed days** are the landing days found in BigQuery or Snowflake, probes excluded (their
  messages carry a `probe` attribute). The day comes from what was replayed, never the clock
  (ADR 0052): AWS's batch pipeline and the Pub/Sub replays move independently.
- A day is checked only once it has **settled**: its newest publish time, in either warehouse, is
  older than `settle` (30 minutes). A replay at `--speed 0` publishes a day in seconds and
  Snowflake loads it a few minutes later, so a run in between must not call it stale.
- For each settled day, **BigQuery and Snowflake hold the same number of distinct messages**
  (`replay_id` with `_event_seq`, else `message_id`: the identity `gcp check` dedupes on, so a
  duplicate delivery doesn't count twice). This also catches a file Snowpipe refused, which no
  other alert sees (ADR 0054's stated gap). Days listed in `exempt` skip this comparison
  (2026-11-04 was replayed before Snowflake's path existed).
- **AWS has finished the day:** its newest `done/<D>` marker is on or after it. Markers are a
  watermark (ADR 0023: days run in order, one marker per finished day), so the newest one covers
  every day before it.

A run is `fresh`, `stale` (a rule failed) or `error` (a cloud couldn't be read: that is not
evidence of freshness). After `snowflake_until` (the trial's end) Snowflake is `retired`: not
read, and only BigQuery and AWS are compared.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

EVENT = "lhs_freshness"  # terraform/gcp/freshness.tf's log-based metric filters on this
FRESH, STALE, ERROR = "fresh", "stale", "error"
DONE_PREFIX = "airflow/done/"  # s3://lhs-<acct>-ops/airflow/done/<D> (ADR 0023)

# One fixed statement per warehouse. Snowflake reuses a persisted result only for the exact same
# text over unchanged data, so nothing in it varies between runs (no bound day, no clock): the
# settle rule is applied here, in Python, to the newest publish time each day returns.
BIGQUERY_SQL = (
    "SELECT _landing_date AS day, "
    "COUNT(DISTINCT COALESCE(JSON_VALUE(attributes, '$.replay_id') || '/' || "
    "CAST(_event_seq AS STRING), message_id)) AS messages, "
    "MAX(publish_time) AS newest "
    "FROM `{table}` WHERE JSON_VALUE(attributes, '$.probe') IS NULL "
    "GROUP BY day"
)
SNOWFLAKE_SQL = (
    "SELECT _landing_date AS day, "
    "COUNT(DISTINCT COALESCE(attributes:replay_id::VARCHAR || '/' || _event_seq::VARCHAR, "
    "message_id)) AS messages, "
    "MAX(publish_time) AS newest "
    "FROM LHS_GCP.RAW.TRANSACTIONS WHERE attributes:probe IS NULL "
    "GROUP BY day ORDER BY day"
)


@dataclass(frozen=True)
class DayStat:
    messages: int
    newest: datetime  # UTC, naive


Days = dict[date, DayStat]


@dataclass
class Source:
    """What one cloud gave: data, an error, or (Snowflake after the trial) retired."""

    name: str
    data: object = None
    error: str | None = None
    retired: bool = False

    @property
    def ok(self) -> bool:
        return self.error is None and not self.retired


@dataclass
class Report:
    status: str
    problems: list[str] = field(default_factory=list)
    checked: list[str] = field(default_factory=list)
    settling: list[str] = field(default_factory=list)
    exempt: list[str] = field(default_factory=list)
    aws_newest_done: str | None = None
    snowflake: str = "read"

    def log_entry(self) -> dict:
        """One structured log line (Cloud Run turns stdout JSON into jsonPayload)."""
        return {
            "event": EVENT,
            "status": self.status,
            "severity": {FRESH: "INFO", STALE: "WARNING", ERROR: "ERROR"}[self.status],
            "message": self.summary(),
            "problems": self.problems,
            "checked_days": self.checked,
            "settling_days": self.settling,
            "exempt_days": self.exempt,
            "aws_newest_done": self.aws_newest_done,
            "snowflake": self.snowflake,
        }

    def summary(self) -> str:
        head = f"freshness {self.status}: {len(self.checked)} day(s) checked"
        if self.settling:
            head += f", {len(self.settling)} settling"
        if self.snowflake == "retired":
            head += ", Snowflake retired (trial over)"
        return head + ("" if not self.problems else "; " + "; ".join(self.problems))


def newest_done(keys: Iterable[str]) -> date | None:
    """The newest `done/<D>` marker among S3 keys; anything else under the prefix is ignored."""
    days = []
    for key in keys:
        m = re.fullmatch(re.escape(DONE_PREFIX) + r"(\d{4}-\d{2}-\d{2})", key)
        if m:
            days.append(date.fromisoformat(m.group(1)))
    return max(days, default=None)


def to_days(rows: Iterable[tuple]) -> Days:
    """(day, messages, newest) rows from either warehouse; newest made naive UTC."""
    out: Days = {}
    for day, messages, newest in rows:
        if isinstance(day, datetime):
            day = day.date()
        if newest.tzinfo is not None:  # BigQuery's TIMESTAMP is aware; Snowflake's NTZ isn't
            newest = (newest - newest.utcoffset()).replace(tzinfo=None)
        out[day] = DayStat(int(messages), newest)
    return out


def snowflake_retired(today: date, until: date | None) -> bool:
    """True from the day after `until`: the trial is over (or its credit ran out and the owner
    moved `until` back to that day)."""
    return until is not None and today > until


def evaluate(
    now: datetime,
    bigquery: Source,
    snowflake: Source,
    aws: Source,
    exempt: set[date],
    settle: timedelta = timedelta(minutes=30),
) -> Report:
    """Apply the rules in the module docstring. `now` is naive UTC."""
    problems: list[str] = []
    errors = [s for s in (bigquery, snowflake, aws) if s.error is not None]
    for s in errors:
        problems.append(f"{s.name} unreadable: {s.error}")

    bq: Days = bigquery.data if bigquery.ok else {}
    sf: Days = snowflake.data if snowflake.ok else {}
    compare_warehouses = bigquery.ok and snowflake.ok
    done: date | None = aws.data if aws.ok else None

    report = Report(status=FRESH, snowflake="retired" if snowflake.retired else "read")
    report.aws_newest_done = done.isoformat() if done else None

    for day in sorted(set(bq) | set(sf)):
        newest = max(s.newest for s in (bq.get(day), sf.get(day)) if s is not None)
        if now - newest < settle:
            report.settling.append(day.isoformat())
            continue
        report.checked.append(day.isoformat())
        if day in exempt:
            report.exempt.append(day.isoformat())
        elif compare_warehouses:
            b = bq[day].messages if day in bq else 0
            s = sf[day].messages if day in sf else 0
            if b != s:
                problems.append(f"{day}: bigquery {b:,} messages, snowflake {s:,}")
        if aws.ok and (done is None or done < day):
            problems.append(
                f"{day}: AWS has not finished it (newest done/ marker {done or 'none'})"
            )

    report.problems = problems
    if errors:
        report.status = ERROR
    elif problems:
        report.status = STALE
    return report
