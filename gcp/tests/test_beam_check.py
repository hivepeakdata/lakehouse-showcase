"""`gcp beam-check`'s comparison (slice 5, ADR 0053) on local frames: no network, no credentials."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import polars as pl

from lhs_gcp import spend
from lhs_gcp.stream_tables import latest_watermark

DAY = date(2026, 12, 7)
MONEY = pl.Decimal(18, 2)


def ts(hms: str, day: str = "2026-12-07") -> datetime:
    return datetime.fromisoformat(f"{day}T{hms}+00:00")


def us(t: datetime) -> int:
    return int(t.timestamp()) * 1_000_000 + t.microsecond


def landing(rows: list[tuple]) -> pl.DataFrame:
    """(account_id, status, updated_at, amount)"""
    return pl.DataFrame(
        [
            {
                "account_id": a,
                "status": s,
                "updated_at": u,
                "amount": None if m is None else Decimal(m),
            }
            for a, s, u, m in rows
        ],
        schema={
            "account_id": pl.String,
            "status": pl.String,
            "updated_at": pl.Datetime("us", "UTC"),
            "amount": MONEY,
        },
    )


def panes(rows: list[tuple]) -> pl.DataFrame:
    """(account_id, status, window_start, events, amount, late_events, late_amount, index)"""
    return pl.DataFrame(
        [
            {
                "account_id": a,
                "status": s,
                "window_start": w,
                "window_end": w.replace(minute=w.minute + 1),
                "events": e,
                "amount": Decimal(m),
                "late_events": le,
                "late_amount": Decimal(lm),
                "pane_index": i,
                "pane_timing": "LATE" if i else "ON_TIME",
                "_job_name": "job",
            }
            for a, s, w, e, m, le, lm, i in rows
        ],
        schema={
            "account_id": pl.String,
            "status": pl.String,
            "window_start": pl.Datetime("us", "UTC"),
            "window_end": pl.Datetime("us", "UTC"),
            "events": pl.Int64,
            "amount": pl.Decimal(38, 9),
            "late_events": pl.Int64,
            "late_amount": pl.Decimal(38, 9),
            "pane_index": pl.Int64,
            "pane_timing": pl.String,
            "_job_name": pl.String,
        },
    )


def spark(rows: list[tuple]) -> pl.DataFrame:
    """(account_id, status, window_start, events, amount, late_events, late_amount)"""
    return pl.DataFrame(
        [
            {
                "account_id": a,
                "status": s,
                "window_start": w,
                "window_end": w.replace(minute=w.minute + 1),
                "events": e,
                "amount": Decimal(m),
                "late_events": le,
                "late_amount": Decimal(lm),
            }
            for a, s, w, e, m, le, lm in rows
        ],
        schema={
            "account_id": pl.String,
            "status": pl.String,
            "window_start": pl.Datetime("us", "UTC"),
            "window_end": pl.Datetime("us", "UTC"),
            "events": pl.Int64,
            "amount": pl.Decimal(28, 2),
            "late_events": pl.Int64,
            "late_amount": pl.Decimal(28, 2),
        },
    )


def events(rows: list[tuple]) -> pl.DataFrame:
    """(account_id, status, updated_at, _landing_date)"""
    return pl.DataFrame(
        [
            {
                "account_id": a,
                "status": s,
                "updated_at": u,
                "_landing_date": d,
                "_parse_error": None,
            }
            for a, s, u, d in rows
        ],
        schema={
            "account_id": pl.String,
            "status": pl.String,
            "updated_at": pl.Datetime("us", "UTC"),
            "_landing_date": pl.Date,
            "_parse_error": pl.String,
        },
    )


W0, W1, LATE_W = ts("10:00:00"), ts("23:55:00"), ts("09:00:00", "2026-12-06")
LANDING = landing(
    [
        ("a1", "cleared", ts("10:00:05"), "10.00"),
        ("a1", "cleared", ts("10:00:40"), "-2.50"),  # a refund: net spend
        (None, None, ts("10:00:10"), None),  # null key, null amount
        ("a1", "cleared", None, "99.00"),  # no event time: not counted
        ("a2", "pending", ts("23:55:30"), "1.00"),  # open in Spark (after its watermark)
        ("a3", "cleared", ts("09:00:01", "2026-12-06"), "4.00"),  # a late landing row
    ]
)
BEAM = panes(
    [
        ("a1", "cleared", W0, 1, "10.00", 0, "0", 0),
        ("a1", "cleared", W0, 0, "0", 1, "-2.50", 1),  # its refund came late on Dataflow
        (None, None, W0, 1, "0", 0, "0", 0),
        ("a2", "pending", W1, 1, "1.00", 0, "0", 0),
        ("a3", "cleared", LATE_W, 1, "4.00", 0, "0", 0),
    ]
)
SPARK = spark(
    [
        ("a1", "cleared", W0, 2, "7.50", 0, "0"),  # Spark had both on time: same total
        (None, None, W0, 1, "0", 0, "0"),
    ]
)
EVENTS = events(
    [
        ("a1", "cleared", ts("10:00:05"), DAY),
        ("a1", "cleared", ts("10:00:40"), DAY),
        (None, None, ts("10:00:10"), DAY),
        ("a2", "pending", ts("23:55:30"), DAY),
    ]
)
WATERMARK = us(ts("23:50:00"))


def run(beam=BEAM, spark_rows=SPARK, ev=EVENTS, land=LANDING):
    return spend.check(DAY, "job", beam, land, spark_rows, ev, WATERMARK)


def test_equal_totals_pass_whatever_the_split():
    r = run()
    assert r.ok, r.problems
    assert r.landing.compared == 4
    assert r.spark.diff.compared == 2  # a1 and the null key; a2 is open, a3 another day
    assert r.spark.open_keys == 1
    assert r.beam.late_panes == 1
    assert r.reference_events == 5
    assert r.summary()[-1] == "  OK"


def test_a_copy_of_a_pane_is_removed_and_reported():
    r = run(beam=pl.concat([BEAM, BEAM.head(1)]))
    assert r.ok and r.beam.duplicate_panes == 1


def test_a_drains_empty_final_pane_is_counted_and_changes_nothing():
    # slice 5's run: the drain fired one more pane per window, 0 events, after the late ones
    drained = panes([("a2", "pending", W1, 0, "0", 0, "0", 1)])
    r = run(beam=pl.concat([BEAM, drained]))
    assert r.ok, r.problems
    assert r.beam.empty_panes == 1 and r.beam.duplicate_panes == 0
    assert "1 empty" in r.summary()[0]


def test_a_pane_twice_with_different_values_fails():
    other = BEAM.head(1).with_columns(events=pl.lit(5, pl.Int64))
    r = run(beam=pl.concat([BEAM, other]))
    assert not r.ok and any("different values" in p for p in r.problems)


def test_a_missing_window_fails_on_both_sides():
    r = run(beam=BEAM.filter(pl.col("account_id").is_not_null()))
    assert any(p.startswith("landing: 1 key(s) missing") for p in r.problems)
    assert any(p.startswith("spend_by_minute: 1 key(s) missing") for p in r.problems)


def test_an_amount_off_by_a_cent_fails():
    off = BEAM.with_columns(
        amount=pl.when(pl.col("account_id") == "a2")
        .then(pl.lit(Decimal("1.01")).cast(pl.Decimal(38, 9)))
        .otherwise(pl.col("amount"))
    )
    r = run(beam=off)
    assert any(p.startswith("landing: 1 key(s) differ") for p in r.problems)


def test_an_extra_window_fails():
    extra = panes([("a9", "cleared", W0, 1, "1.00", 0, "0", 0)])
    assert not run(beam=pl.concat([BEAM, extra])).ok


def test_a_key_with_another_landing_days_event_is_not_compared_with_spark():
    mixed_spark = SPARK.with_columns(
        events=pl.when(pl.col("account_id") == "a1").then(3).otherwise(pl.col("events"))
    )
    mixed_events = pl.concat(
        [EVENTS, events([("a1", "cleared", ts("10:00:50"), date(2026, 12, 8))])]
    )
    r = run(spark_rows=mixed_spark, ev=mixed_events)
    assert r.ok, r.problems
    assert r.spark.mixed_keys == 1 and r.spark.diff.compared == 1


def test_a_day_never_streamed_through_kafka_is_checked_on_landing_alone():
    r = run(spark_rows=SPARK.clear(), ev=EVENTS.clear())
    assert r.ok and r.spark.diff is None
    assert "not streamed through Kafka" in r.summary()[2]


def test_no_landing_folder_or_no_rows_fail():
    assert "no landing folder for the day" in run(land=None).problems
    assert not run(beam=BEAM.clear()).ok


def test_the_watermark_is_the_newest_snapshot_that_has_one():
    class Snap:
        def __init__(self, ms: int, summary: dict):
            self.timestamp_ms, self.summary = ms, summary

    snaps = [
        Snap(1, {"lhs.watermark-us": "10"}),
        Snap(3, {"operation": "replace"}),  # compaction: no watermark
        Snap(2, {"lhs.watermark-us": "20"}),
    ]
    assert latest_watermark(snaps) == 20
    assert latest_watermark([Snap(1, {})]) is None
