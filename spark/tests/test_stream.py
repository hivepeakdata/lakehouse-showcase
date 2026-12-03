"""The streaming job and `stream check` under local Spark and Iceberg (slice 3, part A; D8).

Messages are built by the producer's own encoder from the session's landing tree
(`stream_messages`); a file source, one file per micro-batch, stands in for Kafka. No broker, no
network.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from lhs_bronze.bronze import run_day
from lhs_bronze.bronze import table_ident as bronze_ident
from lhs_bronze.landing import Landing
from lhs_stream.check import check_aggregate, check_day, checksum
from lhs_stream.cli import days_from
from lhs_stream.job import (
    BATCH_ID,
    QUERY_ID,
    WATERMARK,
    WATERMARK_BEFORE,
    StreamWriter,
    ensure_tables,
    parse,
    start,
)
from lhs_stream.schema import (
    DATABASE,
    EVENTS,
    SPEND,
    TABLE,
    compared_columns,
    events_schema,
    landing_columns,
    message_schema,
    table_ident,
)
from tests import stream_messages as sm
from tests.conftest import PLATFORM, new_catalog

DAYS = [date(2024, 6, 30), date(2024, 7, 1), date(2024, 7, 2)]  # across the 2024-07-01 rename
DAY = DAYS[0]
BATCH = 15  # messages per micro-batch (a scale-0.05 day has a few dozen)


def stream_catalog(spark, warehouse: Path, spec) -> str:
    catalog = new_catalog(spark, warehouse)
    spark.sql(f"CREATE NAMESPACE {catalog}.{DATABASE}")
    ensure_tables(spark, catalog, spec)
    return catalog


def spend_rows(spark, catalog: str) -> list[dict]:
    # Minutes formatted by Spark (UTC): collected timestamps come back in the laptop's zone.
    ident = table_ident(catalog, SPEND)
    spark.sql(f"REFRESH TABLE {ident}")
    df = spark.table(ident).withColumn("minute", F.date_format("window_start", "HH:mm"))
    return [r.asDict() for r in df.orderBy("window_start", "status").collect()]


def by_minute(rows: list[dict]) -> dict[str, dict]:
    return {r["minute"]: r for r in rows}


def snapshots(spark, catalog: str, table: str) -> list[dict]:
    q = f"SELECT summary FROM {table_ident(catalog, table)}.snapshots ORDER BY committed_at"
    return [dict(r["summary"]) for r in spark.sql(q).collect()]


# ---------------------------------------------------------------- schema and parsing


def test_message_schema_comes_from_the_spec(spec):
    names = [f.name for f in message_schema(spec)]
    spec_cols = [n for n, _ in spec.table(TABLE).columns]
    meta = [n for n, _ in spec.metadata_columns]
    assert names[:3] == spec_cols[:3]
    for n in spec_cols + meta:
        assert n in names
    renamed = [r.new for r in spec.table(TABLE).renames]
    assert renamed and all(n in names for n in renamed)  # both sides of the rename
    assert names[-2:] == ["_landing_date", "_event_seq"]
    lineage = [f.name for f in events_schema(spec)][len(names) :]
    assert lineage == [
        "_topic",
        "_kafka_partition",
        "_offset",
        "_kafka_ts",
        "_ingested_at",
        "_micro_batch_id",
        "_run_id",
        "_parse_error",
        "_raw",
    ]
    assert compared_columns(spec) == [n for n, _ in landing_columns(spec)] + ["_landing_date"]


def test_types_match_bronze(spark, spec, landing_root, catalog):
    """The stream parses into exactly the types bronze reads from parquet."""
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, DAY, "r")
    bronze = {f.name: f.dataType for f in spark.table(bronze_ident(catalog, TABLE)).schema}
    for f in message_schema(spec):
        if f.name in bronze:
            assert f.dataType == bronze[f.name], f.name


@pytest.mark.parametrize("day", [DAYS[0], DAYS[1]], ids=["merchant_name", "merchant_descriptor"])
def test_parsed_day_equals_bronze(spark, spec, landing_root, catalog, tmp_path, day):
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, day, "r")
    rows = sm.landing_day(sm.Topic(), landing_root, PLATFORM, day)
    parsed = parse(sm.static_batch(spark, rows, tmp_path / "b.parquet"), spec, 7, "run-x")
    assert parsed.filter(F.col("_parse_error").isNotNull()).count() == 0
    assert parsed.filter(F.col("_raw").isNotNull()).count() == 0
    bronze = spark.table(bronze_ident(catalog, TABLE)).filter(F.col("_landing_date") == day)
    cols = compared_columns(spec)
    assert checksum(parsed, cols) == checksum(bronze, cols)
    assert bronze.select(cols).exceptAll(parsed.select(cols)).isEmpty()
    first = parsed.orderBy("_kafka_partition", "_offset").first()
    assert first["_topic"] == sm.TOPIC and first["_run_id"] == "run-x"
    assert first["_micro_batch_id"] == 7 and first["_batch_id"].startswith(PLATFORM)
    assert first["_kafka_ts"] is not None and first["_ingested_at"] is not None


def test_a_message_that_does_not_parse_is_kept(spark, spec, landing_root, tmp_path):
    good = sm.template(landing_root, PLATFORM, DAY)
    values = {
        "good": json.dumps(good),
        "not json": "not json",
        "wrong type": json.dumps(dict(good, amount="abc")),
        "no micros": json.dumps(dict(good, updated_at="2024-06-30 10:00:00")),
        "array": "[1, 2]",
        "no landing day": json.dumps({k: v for k, v in good.items() if k != "_landing_date"}),
        "null": None,
    }
    topic = sm.Topic()
    rows = [sm.raw(topic, v) for v in values.values()]
    parsed = parse(sm.static_batch(spark, rows, tmp_path / "b.parquet"), spec, 0, "r")
    got = {r["_offset"]: r for r in parsed.collect()}
    assert len(got) == len(values)  # nothing dropped
    by_name = dict(zip(values, sorted(got.values(), key=lambda r: r["_offset"]), strict=True))
    assert by_name["good"]["_parse_error"] is None and by_name["good"]["_raw"] is None
    for name, value in values.items():
        if name in ("good", "null"):
            continue
        assert by_name[name]["_parse_error"], name
        assert by_name[name]["_raw"] == value, name
    assert by_name["null"]["_parse_error"] == "null value"
    assert by_name["no landing day"]["_parse_error"] == "no _landing_date"
    assert by_name["wrong type"]["id"] == good["id"]  # what did parse is kept too


# ---------------------------------------------------------------- watermark and late events


@pytest.fixture
def three_batches(spark, spec, landing_root, tmp_path):
    """Three micro-batches for one account on DAY, written by query qA:

    b0: 10:00:30, 10:20:10           watermark -> 10:10:10; closes the 10:00 window
    b1: 10:05:00 (late), 10:15:00    10:05 ended at or before 10:10:10; watermark unchanged
    b2: 10:40:00                     watermark -> 10:30:00; closes 10:15 and 10:20
    """
    catalog = stream_catalog(spark, tmp_path / "wh", spec)
    base = sm.template(landing_root, PLATFORM, DAY)
    topic = sm.Topic()
    t = lambda h, m, s=0: sm.at(DAY, h, m, s)  # noqa: E731
    batches = [
        [sm.event(topic, base, t(10, 0, 30), "10.00"), sm.event(topic, base, t(10, 20, 10))],
        [sm.event(topic, base, t(10, 5), "7.25"), sm.event(topic, base, t(10, 15), "3.50")],
        [sm.event(topic, base, t(10, 40))],
    ]
    frames = [sm.static_batch(spark, b, tmp_path / f"b{i}.parquet") for i, b in enumerate(batches)]
    writer = StreamWriter(catalog, spec, "run-a", query_id="qA")
    return catalog, writer, frames, base, topic


def test_watermark_closes_windows_and_counts_late_events(spark, spec, three_batches):
    catalog, writer, frames, _, _ = three_batches
    results = [writer.process(f, i) for i, f in enumerate(frames)]
    assert [r.appended for r in results] == [True, True, True]
    assert [(r.closed_rows, r.late_rows) for r in results] == [(1, 0), (0, 1), (2, 0)]

    rows = by_minute(spend_rows(spark, catalog))
    assert sorted(rows) == ["10:00", "10:05", "10:15", "10:20"]  # 10:40 is still open
    assert (rows["10:00"]["events"], rows["10:00"]["late_events"]) == (1, 0)
    assert str(rows["10:00"]["amount"]) == "10.00"
    assert (rows["10:05"]["events"], rows["10:05"]["late_events"]) == (0, 1)
    assert str(rows["10:05"]["late_amount"]) == "7.25"
    assert (rows["10:15"]["events"], rows["10:15"]["late_events"]) == (1, 0)
    assert str(rows["10:15"]["amount"]) == "3.50"
    assert rows["10:20"]["events"] == 1
    assert rows["10:20"]["_micro_batch_id"] == 2 and rows["10:05"]["_micro_batch_id"] == 1

    marks = [s for s in snapshots(spark, catalog, EVENTS) if QUERY_ID in s]
    assert [s[BATCH_ID] for s in marks] == ["0", "1", "2"]
    assert WATERMARK_BEFORE not in marks[0]
    assert [int(s[WATERMARK]) for s in marks] == [r.watermark for r in results]
    assert results[2].watermark - results[0].watermark == 19 * 60_000_000 + 50_000_000

    agg = check_aggregate(spark, catalog, spec, DAY)
    assert agg.ok
    assert (agg.closed_windows, agg.closed_events, agg.counted, agg.late) == (4, 4, 3, 1)
    assert agg.open_events == 1


def test_a_replayed_batch_is_skipped(spark, spec, three_batches):
    catalog, writer, frames, _, _ = three_batches
    for i, f in enumerate(frames):
        writer.process(f, i)
    events_before = spark.table(table_ident(catalog, EVENTS)).count()
    snaps_before = len(snapshots(spark, catalog, EVENTS)), len(snapshots(spark, catalog, SPEND))
    spend_before = spend_rows(spark, catalog)

    again = writer.process(frames[2], 2)  # Spark replays the last batch after a crash

    assert not again.appended and again.merged == 0
    assert spark.table(table_ident(catalog, EVENTS)).count() == events_before
    snaps_after = len(snapshots(spark, catalog, EVENTS)), len(snapshots(spark, catalog, SPEND))
    assert snaps_after[0] == snaps_before[0]
    assert spend_rows(spark, catalog) == spend_before
    assert check_aggregate(spark, catalog, spec, DAY).ok


def test_a_crash_between_the_two_writes_redoes_only_the_merge(spark, spec, three_batches):
    catalog, writer, frames, _, _ = three_batches
    writer.process(frames[0], 0)
    writer.process(frames[1], 1)

    real_merge = writer.merge_spend

    def crash(*_args, **_kwargs):
        raise RuntimeError("killed after the events commit")

    writer.merge_spend = crash
    with pytest.raises(RuntimeError):
        writer.process(frames[2], 2)
    writer.merge_spend = real_merge
    assert spark.table(table_ident(catalog, EVENTS)).count() == 5  # b2 is in, spend isn't

    replay = writer.process(frames[2], 2)
    assert not replay.appended and replay.closed_rows == 2
    assert spark.table(table_ident(catalog, EVENTS)).count() == 5
    rows = by_minute(spend_rows(spark, catalog))
    assert sorted(rows) == ["10:00", "10:05", "10:15", "10:20"]
    assert check_aggregate(spark, catalog, spec, DAY).ok


def test_a_new_query_carries_the_watermark_on(spark, spec, three_batches, tmp_path):
    """A new checkpoint (a new window) starts its batch ids at 0 again; the watermark goes on,
    so a window already closed takes a re-read event as late instead of counting it twice."""
    catalog, writer, frames, base, topic = three_batches
    last = [writer.process(f, i) for i, f in enumerate(frames)][-1]
    other = StreamWriter(catalog, spec, "run-b", query_id="qB")
    t = lambda h, m: sm.at(DAY, h, m)  # noqa: E731
    batch = [sm.event(topic, base, t(10, 15), "1.00"), sm.event(topic, base, t(10, 50))]
    result = other.process(sm.static_batch(spark, batch, tmp_path / "qb0.parquet"), 0)
    assert result.appended
    assert result.watermark_before == last.watermark
    rows = by_minute(spend_rows(spark, catalog))
    assert (rows["10:15"]["events"], rows["10:15"]["late_events"]) == (1, 1)
    assert rows["10:15"]["_query_id"] == "qB"
    assert check_aggregate(spark, catalog, spec, DAY).ok


# ---------------------------------------------------------------- end to end, with a restart


@pytest.fixture(scope="module")
def streamed(spark, spec, landing_root, tmp_path_factory):
    """Three landing days through a real streaming query (file source, one file per batch):

    1. the first day's batches, then the query stops;
    2. the last batch's entry in the checkpoint's commit log is deleted, as if the job was killed
       after writing the batch but before Spark recorded it;
    3. the other two days arrive and the query restarts from the same checkpoint: Spark replays
       the last batch of step 1, then reads the new files.

    Bronze loads the same three days from landing, in the same catalog.
    """
    root = tmp_path_factory.mktemp("streamed")
    catalog = stream_catalog(spark, root / "wh", spec)
    source_dir, checkpoint = root / "source", root / "checkpoint"
    topic = sm.Topic()
    files = 0

    def add_day(day: date) -> None:
        nonlocal files
        for chunk in sm.chunks(sm.landing_day(topic, landing_root, PLATFORM, day), BATCH):
            sm.write_batch(chunk, source_dir / f"{files:04d}.parquet", mtime=1e9 + files)
            files += 1

    def run(run_id: str) -> StreamWriter:
        source = (
            spark.readStream.schema(sm.KAFKA_DDL)
            .option("maxFilesPerTrigger", 1)
            .parquet(str(source_dir))
        )
        query, writer = start(
            spark, source, catalog, spec, str(checkpoint), run_id, {"availableNow": True}
        )
        query.awaitTermination()
        return writer

    add_day(DAYS[0])
    first = run("run-1")
    last = max(int(p.name) for p in (checkpoint / "commits").iterdir() if p.name.isdigit())
    (checkpoint / "commits" / str(last)).unlink()
    for crc in (checkpoint / "commits").glob(f".{last}.crc"):
        crc.unlink()
    for day in DAYS[1:]:
        add_day(day)
    second = run("run-2")

    landing = Landing.open(landing_root, PLATFORM)
    for day in DAYS:
        run_day(spark, landing, spec, catalog, day, "bronze")
    return catalog, first, second, last, files


def test_restart_replays_the_uncommitted_batch_without_duplicates(streamed):
    _, first, second, last, files = streamed
    assert len(first.results) == last + 1
    replay = second.results[0]
    assert replay.batch_id == last and not replay.appended and replay.merged == 0
    assert all(r.appended for r in first.results + second.results[1:])
    assert len(first.results) + len(second.results) - 1 == files
    assert first.query_id == second.query_id  # one checkpoint, one query identity


def test_stream_check_passes_for_every_streamed_day(spark, spec, streamed):
    catalog = streamed[0]
    results = [check_day(spark, catalog, spec, day) for day in DAYS]
    for r in results:
        assert r.ok, r.summary()
        assert r.stream_rows == r.bronze_rows > 0 and r.replays == 0
        assert r.aggregate.closed_windows > 0
        assert r.aggregate.counted + r.aggregate.late == r.aggregate.closed_events
    assert results[-1].aggregate.open_events > 0  # the last minutes wait for later events


def test_streamed_rows_carry_kafka_lineage(spark, streamed):
    catalog, first, second, _, _ = streamed
    df = spark.table(table_ident(catalog, EVENTS))
    assert df.select("_topic").distinct().collect()[0][0] == sm.TOPIC
    assert df.select("_kafka_partition").distinct().count() == sm.PARTITIONS
    assert df.groupBy("_kafka_partition", "_offset").count().filter("count > 1").isEmpty()
    assert {r[0] for r in df.select("_run_id").distinct().collect()} == {"run-1", "run-2"}
    assert df.filter(F.col("_landing_date").isNull()).isEmpty()


# ---------------------------------------------------------------- the check failing


@pytest.fixture
def one_day(spark, spec, landing_root, tmp_path):
    """DAY streamed (direct batches) and loaded by bronze, in a fresh catalog."""
    catalog = stream_catalog(spark, tmp_path / "wh", spec)
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, DAY, "bronze")
    topic = sm.Topic()
    rows = sm.landing_day(topic, landing_root, PLATFORM, DAY)
    writer = StreamWriter(catalog, spec, "run-1", query_id="q1")
    for i, chunk in enumerate(sm.chunks(rows, BATCH)):
        writer.process(sm.static_batch(spark, chunk, tmp_path / f"b{i}.parquet"), i)
    assert check_day(spark, catalog, spec, DAY).ok
    return catalog, rows, topic


def test_check_fails_on_a_changed_value(spark, spec, one_day):
    catalog = one_day[0]
    spark.sql(
        f"UPDATE {table_ident(catalog, EVENTS)} SET amount = amount + 0.01 "
        f"WHERE _kafka_partition = 0 AND _offset = 0"
    )
    r = check_day(spark, catalog, spec, DAY)
    assert r.problems == ["checksums differ"]


def test_check_fails_on_a_missing_row(spark, spec, one_day):
    catalog = one_day[0]
    spark.sql(
        f"DELETE FROM {table_ident(catalog, EVENTS)} WHERE _kafka_partition = 0 AND _offset = 0"
    )
    r = check_day(spark, catalog, spec, DAY)
    assert r.stream_rows == r.bronze_rows - 1
    assert any(p.startswith("rows differ") for p in r.problems)


def test_check_removes_rereads_of_the_same_offsets(spark, spec, one_day, tmp_path):
    """A new checkpoint reading the topic again appends the same messages: the check removes
    them by partition and offset and reports them; the aggregate took them as late."""
    catalog, rows, _ = one_day
    reread = StreamWriter(catalog, spec, "run-2", query_id="q2")
    reread.process(sm.static_batch(spark, rows[:BATCH], tmp_path / "again.parquet"), 0)
    r = check_day(spark, catalog, spec, DAY)
    assert r.ok, r.summary()
    assert r.replays == len(rows[:BATCH])
    assert r.aggregate.late >= 1


def test_check_fails_on_a_parse_error(spark, spec, one_day, tmp_path):
    catalog, _, topic = one_day
    writer = StreamWriter(catalog, spec, "run-2", query_id="q3")
    writer.process(sm.static_batch(spark, [sm.raw(topic, "{oops")], tmp_path / "bad.parquet"), 0)
    r = check_day(spark, catalog, spec, DAY)
    assert r.problems == [f"1 parse error(s) in {EVENTS}"]


def test_check_fails_when_a_day_is_missing_on_either_side(spark, spec, one_day):
    catalog = one_day[0]
    other = DAYS[2]
    assert check_day(spark, catalog, spec, other).problems[:2] == [
        "day not in bronze",
        "day not streamed",
    ]
    spark.sql(f"DELETE FROM {bronze_ident(catalog, TABLE)} WHERE _landing_date = '{DAY}'")
    r = check_day(spark, catalog, spec, DAY)
    assert "day not in bronze" in r.problems


def test_check_fails_when_the_aggregate_disagrees(spark, spec, one_day):
    catalog = one_day[0]
    spark.sql(
        f"UPDATE {table_ident(catalog, SPEND)} SET late_events = late_events + 1 "
        f"WHERE window_start = (SELECT min(window_start) FROM {table_ident(catalog, SPEND)} "
        f"WHERE window_start >= '{DAY}')"
    )
    r = check_day(spark, catalog, spec, DAY)
    assert r.problems == [f"{SPEND}: 1 window(s) disagree with the events"]


def test_check_names_missing_tables(spark, spec, tmp_path):
    catalog = new_catalog(spark, tmp_path / "empty")
    r = check_day(spark, catalog, spec, DAY)
    assert not r.ok and len(r.missing) == 3


def test_days_from():
    d = date(2026, 10, 15)
    assert days_from([d], None, None) == [d]
    assert days_from(None, d, date(2026, 10, 17)) == [d, date(2026, 10, 16), date(2026, 10, 17)]
    with pytest.raises(ValueError):
        days_from(None, d, None)


def test_stream_entry_parses_days():
    import importlib.util

    path = Path(__file__).resolve().parents[1] / "glue/stream_entry.py"
    module_spec = importlib.util.spec_from_file_location("stream_entry", path)
    entry = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(entry)
    assert entry.parse_days("2026-10-15:2026-10-17")[-1] == date(2026, 10, 17)
    assert entry.parse_days("2026-10-15,2026-10-20") == [date(2026, 10, 15), date(2026, 10, 20)]


# ---------------------------------------------------------------- stop when idle (slice 4)


class FakeQuery:
    """`awaitTermination` advances a fake clock; `script` gives the status per poll."""

    def __init__(self, writer, clock, script):
        self.writer, self.clock, self.script = writer, clock, list(script)
        self.stopped = False
        self.status = {}

    def awaitTermination(self, timeout=None):  # noqa: N802 (Spark's name)
        if self.stopped or timeout is None:
            return True
        self.clock[0] += timeout
        if not self.script:
            return True  # ended on its own
        rows, self.status = self.script.pop(0)
        if rows:
            self.writer.results.append(type("R", (), {"rows": rows})())
        return False

    def stop(self):
        self.stopped = True


def _idle(script, idle=10.0, grace=600.0):
    from lhs_stream.job import run_until_idle

    writer = type("W", (), {"results": []})()
    clock = [0.0]
    query = FakeQuery(writer, clock, script)
    stopped = run_until_idle(
        query, writer, idle, poll_seconds=5, clock=lambda: clock[0], first_event_grace=grace
    )
    return stopped, query, clock[0]


def test_idle_stop_waits_for_the_first_event():
    quiet = [(0, {})] * 6  # 30 s with nothing: the producer hasn't started
    stopped, query, t = _idle(quiet + [(10, {})] + [(0, {})] * 3)
    assert stopped and query.stopped and t == 45  # the event at 35 s, then 10 s idle


def test_idle_stop_ends_a_run_that_never_sees_an_event():
    stopped, query, t = _idle([(0, {})] * 20, grace=60)
    assert stopped and query.stopped and t == 60


def test_idle_stop_never_stops_during_a_batch_or_with_data_waiting():
    script = [(10, {}), (0, {"isDataAvailable": True}), (0, {}), (0, {"isTriggerActive": True})]
    script += [(0, {}), (0, {})]
    stopped, query, t = _idle(script)
    # Data waiting at 10 s resets the clock; idle 10 s at 20 s, but a trigger is active then.
    assert stopped and t == 25


def test_idle_stop_returns_false_when_the_query_ends_on_its_own():
    stopped, query, _ = _idle([(5, {}), (0, {})])
    assert not stopped and not query.stopped


def test_a_stream_stops_itself_once_drained(spark, spec, landing_root, tmp_path):
    from lhs_stream.job import run_until_idle

    catalog = stream_catalog(spark, tmp_path / "wh", spec)
    source_dir = tmp_path / "source"
    messages = list(sm.landing_day(sm.Topic(), landing_root, PLATFORM, DAY))
    for i, chunk in enumerate(sm.chunks(messages, BATCH)):
        sm.write_batch(chunk, source_dir / f"{i:04d}.parquet", mtime=1e9 + i)
    source = spark.readStream.schema(sm.KAFKA_DDL).parquet(str(source_dir))
    query, writer = start(
        spark, source, catalog, spec, str(tmp_path / "cp"), "run", {"processingTime": "1 second"}
    )
    assert run_until_idle(query, writer, idle_seconds=2, poll_seconds=0.5)
    assert not query.isActive
    spark.sql(f"REFRESH TABLE {table_ident(catalog, EVENTS)}")  # the query's own session wrote it
    assert spark.table(table_ident(catalog, EVENTS)).count() == len(messages)
