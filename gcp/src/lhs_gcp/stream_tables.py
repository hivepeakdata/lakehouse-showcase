"""Spark's side of `gcp beam-check`: `lhs_stream.spend_by_minute` and
`lhs_stream.transaction_events` (ADRs 0031, 0034), read-only through the Glue catalog.

Read with pyiceberg under the caller's AWS credentials (`lhs-showcase-readonly`, as `stream
check` reads them), not through Athena: no query engine, no workgroup, and the read-only
profile is enough. Only what the comparison needs is read: the day's windows, the day's events'
keys and landing days, and the job's watermark from the newest snapshot summary that has one
(`lhs.watermark-us`, ADR 0034), as `lhs_stream.job.latest_watermark` reads it.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import polars as pl

DATABASE = "lhs_stream"
SPEND, EVENTS = "spend_by_minute", "transaction_events"
WATERMARK = "lhs.watermark-us"
REGION = "us-west-2"
EVENT_COLUMNS = ("account_id", "updated_at", "status", "_landing_date", "_parse_error")


def catalog(region: str = REGION):  # -> pyiceberg.catalog.Catalog
    from pyiceberg.catalog import load_catalog

    return load_catalog("glue", type="glue", **{"glue.region": region, "s3.region": region})


def _on_day(column: str, day: date):
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return And(
        GreaterThanOrEqual(column, start.isoformat()),
        LessThan(column, (start + timedelta(days=1)).isoformat()),
    )


def read(cat, day: date) -> tuple[pl.DataFrame, pl.DataFrame, int | None]:
    """(spend_by_minute rows with window_start on `day`, transaction_events rows with updated_at
    on `day`, the watermark in microseconds or None)."""
    spend = cat.load_table(f"{DATABASE}.{SPEND}")
    events = cat.load_table(f"{DATABASE}.{EVENTS}")
    spend_rows = pl.from_arrow(spend.scan(row_filter=_on_day("window_start", day)).to_arrow())
    event_rows = pl.from_arrow(
        events.scan(row_filter=_on_day("updated_at", day), selected_fields=EVENT_COLUMNS).to_arrow()
    )
    return spend_rows, event_rows, latest_watermark(events.snapshots())


def latest_watermark(snapshots) -> int | None:
    marked = [s for s in snapshots if s.summary is not None and s.summary.get(WATERMARK)]
    if not marked:
        return None
    newest = max(marked, key=lambda s: s.timestamp_ms)
    return int(newest.summary.get(WATERMARK))
