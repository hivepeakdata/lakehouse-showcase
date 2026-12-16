"""`gcp check`'s comparison (D6) on local frames: no BigQuery, no credentials, no network."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import polars as pl
import pytest

from lhs_gcp import compare

DAY = date(2026, 10, 15)
COLUMNS = compare.data_columns()


def landing(rows: int = 4, merchant: str = "merchant_descriptor") -> pl.DataFrame:
    """A landing-shaped day: decimal(18,2), naive UTC microseconds, one duplicate row, nulls."""
    base = {c: [None] * rows for c in COLUMNS if c not in ("merchant_name", "merchant_descriptor")}
    df = pl.DataFrame(base, schema={c: pl.String for c in base})
    df = df.with_columns(
        id=pl.Series([f"t{i % 3}" for i in range(rows)]),  # rows 0 and 3 are the same row
        mcc=pl.Series(["5411"] * rows),
        amount=pl.Series([Decimal("50.41"), Decimal("-3.00"), None, Decimal("50.41")][:rows]).cast(
            pl.Decimal(18, 2)
        ),
        original_amount=pl.lit(None, dtype=pl.Decimal(18, 2)),
        updated_at=pl.Series([datetime(2026, 10, 15, 19, 43, 49, 214501)] * rows),
        authorized_at=pl.lit(None, dtype=pl.Datetime("us")),
        cleared_at=pl.lit(None, dtype=pl.Datetime("us")),
        _extracted_at=pl.lit(None, dtype=pl.Datetime("us")),
        transaction_date=pl.lit(DAY),
    ).with_columns(pl.lit("ACME*123").alias(merchant))
    return df


def as_bigquery(df: pl.DataFrame) -> pl.DataFrame:
    """What the subscription writes: NUMERIC (38,9), UTC TIMESTAMPs, both merchant columns,
    the producer's fields and Pub/Sub's metadata, one message id per published row."""
    out = df.with_columns(
        pl.col(pl.Decimal).cast(pl.Decimal(38, 9)),
        pl.col(pl.Datetime).dt.replace_time_zone("UTC"),
        _landing_date=pl.lit(DAY),
        _event_seq=pl.int_range(pl.len(), dtype=pl.Int64),
        message_id=pl.format("m{}", pl.int_range(pl.len())),
        _replay_id=pl.lit("r1"),
        publish_time=pl.lit(datetime(2026, 12, 16, tzinfo=UTC)),
    )
    for c in ("merchant_name", "merchant_descriptor"):
        if c not in out.columns:
            out = out.with_columns(pl.lit(None, dtype=pl.String).alias(c))
    return out.sample(fraction=1.0, shuffle=True, seed=1)  # order means nothing


def as_snowflake(df: pl.DataFrame) -> pl.DataFrame:
    """What the pipe loads, as snowflake.read_day returns it: NUMBER(18,2) unchanged, naive
    TIMESTAMP_NTZ, both merchant columns, the producer's fields, message_id and _replay_id."""
    out = df.with_columns(
        _landing_date=pl.lit(DAY),
        _event_seq=pl.int_range(pl.len(), dtype=pl.Int64),
        message_id=pl.format("m{}", pl.int_range(pl.len())),
        _replay_id=pl.lit("r1"),
    )
    for c in ("merchant_name", "merchant_descriptor"):
        if c not in out.columns:
            out = out.with_columns(pl.lit(None, dtype=pl.String).alias(c))
    return out.reverse()


def test_snowflakes_types_compare_equal_to_landings():
    day = landing()
    assert compare.compare_day(DAY, day, as_snowflake(day), COLUMNS).ok


def test_files_failing_a_day():
    a = compare.FailedFile("a", "Load failed", "", frozenset({DAY}))
    b = compare.FailedFile("b", "Load failed", "", frozenset({date(2000, 1, 1)}))
    c = compare.FailedFile("c", "Load failed", "", None)
    assert compare.files_failing([a, b, c], DAY) == [a, c]


def test_the_compared_columns_are_the_contracts_without_the_producers_fields():
    assert COLUMNS[0] == "id" and "amount" in COLUMNS and "_batch_id" in COLUMNS
    assert "_landing_date" not in COLUMNS and "_event_seq" not in COLUMNS


@pytest.mark.parametrize("merchant", ["merchant_name", "merchant_descriptor"])
def test_a_faithful_day_passes(merchant):
    day = landing(merchant=merchant)
    r = compare.compare_day(DAY, day, as_bigquery(day), COLUMNS)
    assert r.ok, r
    assert (r.landing_rows, r.warehouse_rows, r.duplicate_copies) == (4, 4, 0)
    assert r.summary("bigquery").startswith("2026-10-15 bigquery: ok")


def test_duplicate_deliveries_are_removed_and_reported_not_failed():
    day = landing()
    wh = as_bigquery(day)
    wh = pl.concat([wh, wh.head(2)])  # at-least-once: two messages delivered twice
    r = compare.compare_day(DAY, day, wh, COLUMNS)
    assert r.ok
    assert r.duplicate_copies == 2 and len(r.duplicate_ids) == 2
    assert "2 duplicate deliveries removed" in r.summary("bigquery")


def test_landings_own_duplicate_rows_must_both_arrive():
    """Rows 0 and 3 are identical in landing (ADR 0008): one of them missing is a failure."""
    day = landing()
    wh = as_bigquery(day.head(3))
    r = compare.compare_day(DAY, day, wh, COLUMNS)
    assert not r.ok and (r.missing, r.extra) == (1, 0) and r.missing_ids == ["t0"]


def test_a_publisher_retry_is_a_duplicate_reported_not_failed():
    """The client re-published after a transient error and both attempts landed: a new
    message id, the same replay_id and _event_seq. One message, so one row."""
    day = landing()
    wh = as_bigquery(day)
    retried = wh.head(1).with_columns(message_id=pl.lit("m-retry"))
    r = compare.compare_day(DAY, day, pl.concat([wh, retried]), COLUMNS)
    assert r.ok, r
    assert r.duplicate_copies == 1 and r.duplicate_ids == ["m-retry"]
    assert "1 duplicate deliveries removed" in r.summary("bigquery")


def test_a_second_replay_of_the_day_is_extra_and_fails():
    """The same rows again under another replay_id: the day was published twice."""
    day = landing()
    first = as_bigquery(day)
    second = first.with_columns(
        message_id=pl.format("n{}", pl.int_range(pl.len())), _replay_id=pl.lit("r2")
    )
    r = compare.compare_day(DAY, day, pl.concat([first, second]), COLUMNS)
    assert not r.ok and (r.missing, r.extra) == (0, 4) and r.duplicate_copies == 0


def test_without_replay_id_a_message_is_its_message_id():
    """Rows published before replay_id existed: a new message id is a new message, extra."""
    day = landing()
    wh = as_bigquery(day).with_columns(pl.lit(None, dtype=pl.String).alias("_replay_id"))
    again = wh.head(1).with_columns(message_id=pl.lit("m-again"))
    r = compare.compare_day(DAY, day, pl.concat([wh, again]), COLUMNS)
    assert not r.ok and (r.missing, r.extra) == (0, 1) and r.duplicate_copies == 0
    redelivered = compare.compare_day(DAY, day, pl.concat([wh, wh.head(1)]), COLUMNS)
    assert redelivered.ok and redelivered.duplicate_copies == 1


def test_a_changed_value_is_one_missing_and_one_extra():
    day = landing()
    wh = as_bigquery(day).with_columns(
        amount=pl.when(pl.col("id") == "t1")
        .then(pl.lit(Decimal("3.00")).cast(pl.Decimal(38, 9)))
        .otherwise(pl.col("amount"))
    )
    r = compare.compare_day(DAY, day, wh, COLUMNS)
    assert (r.missing, r.extra) == (1, 1) and r.missing_ids == r.extra_ids == ["t1"]


def test_a_value_in_the_merchant_column_the_day_lacks_is_a_difference():
    day = landing(merchant="merchant_descriptor")
    wh = as_bigquery(day).with_columns(merchant_name=pl.lit("ACME"))
    assert not compare.compare_day(DAY, day, wh, COLUMNS).ok


def test_timestamps_compare_as_instants_at_microseconds():
    day = landing()
    wh = as_bigquery(day).with_columns(pl.col("updated_at") + pl.duration(microseconds=1))
    assert compare.compare_day(DAY, day, wh, COLUMNS).missing == 4


def test_a_day_with_no_landing_rows_never_passes():
    r = compare.compare_day(DAY, None, as_bigquery(landing()).head(0), COLUMNS)
    assert not r.ok and "was the day replayed?" in r.summary("bigquery")
    r = compare.compare_day(DAY, None, as_bigquery(landing()), COLUMNS)
    assert r.extra == 4


def test_non_utc_timestamps_are_refused():
    day = landing().with_columns(pl.col("updated_at").dt.replace_time_zone("America/Denver"))
    with pytest.raises(ValueError, match="must be UTC"):
        compare.row_keys(day, COLUMNS)


def _e(name, by_pipe, status):
    return compare.LoadEntry(name, by_pipe, status, "")


def test_a_pipe_refusal_is_unresolved_until_something_loads_the_file():
    refused = _e("f1.avro", True, "Load failed")
    assert compare.unresolved([refused]) == [refused]
    # A manual COPY that loaded it (the recovery) clears it, named with or without a path.
    assert compare.unresolved([refused, _e("transactions/f1.avro", False, "Loaded")]) == []
    # A manual COPY that failed too doesn't.
    assert compare.unresolved([refused, _e("f1.avro", False, "Load failed")]) == [refused]


def test_a_failed_manual_copy_alone_is_not_the_pipes_refusal():
    assert (
        compare.unresolved([_e("f2.avro", True, "Loaded"), _e("f2.avro", False, "Load failed")])
        == []
    )
    assert compare.unresolved([_e("f3.avro", False, "Load failed")]) == []


def test_only_days_needs_every_file_read_and_exactly_the_days():
    d, other = DAY, date(2000, 1, 2)
    f = lambda days: compare.FailedFile("f", "Load failed", "", days)  # noqa: E731
    assert compare.only_days([f(frozenset({d}))], {d})
    assert not compare.only_days([f(frozenset({d, other}))], {d})  # holds another day too
    assert not compare.only_days([f(None)], {d})  # unreadable
    assert not compare.only_days([], {d})
