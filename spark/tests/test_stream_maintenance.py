"""Maintenance of the streaming tables under local Spark and Iceberg (streaming design,
"Maintenance for lhs_stream"). No Kafka, no network: a day streamed in direct micro-batches, as
the `one_day` fixture of test_stream.py does, and loaded by bronze for `stream check`."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import lhs_stream.maintenance as m
from lhs_bronze.bronze import run_day
from lhs_bronze.landing import Landing
from lhs_stream.check import check_day
from lhs_stream.job import StreamWriter, latest_watermark
from lhs_stream.maintenance import Policy, maintain_table, run_maintenance, watermark_head
from lhs_stream.schema import EVENTS, SPEND, table_ident
from tests import stream_messages as sm
from tests.conftest import PLATFORM
from tests.test_stream import DAY, DAYS, stream_catalog

BATCH = 10  # small batches: several files in DAY's partition


@pytest.fixture
def streamed_day(spark, spec, landing_root, tmp_path):
    """DAY streamed by query q1 in micro-batches of 10, and loaded by bronze."""
    catalog = stream_catalog(spark, tmp_path / "wh", spec)
    run_day(spark, Landing.open(landing_root, PLATFORM), spec, catalog, DAY, "bronze")
    topic = sm.Topic()
    writer = StreamWriter(catalog, spec, "run-1", query_id="q1")
    for i, chunk in enumerate(sm.chunks(sm.landing_day(topic, landing_root, PLATFORM, DAY), BATCH)):
        writer.process(sm.static_batch(spark, chunk, tmp_path / f"b{i}.parquet"), i)
    assert check_day(spark, catalog, spec, DAY).ok
    return catalog, topic


def _later() -> datetime:
    # Every snapshot so far is older, and every commit maintenance makes is newer. The margin
    # must stay below the time maintenance takes to commit: with one second, a fast machine
    # (CI's runner) committed spend_by_minute's compaction before the cut and expired it.
    return datetime.now(UTC) + timedelta(milliseconds=1)


def _snapshots(spark, ident: str) -> list[tuple[int, str]]:
    q = f"SELECT snapshot_id, operation FROM {ident}.snapshots ORDER BY committed_at"
    return [(r[0], r[1]) for r in spark.sql(q).collect()]


def test_maintenance_compacts_and_keeps_the_watermark_and_the_data(spark, spec, streamed_day):
    catalog, _ = streamed_day
    events = table_ident(catalog, EVENTS)
    wm = watermark_head(spark, events)
    before = m.table_checksum(spark, events)
    stream_commits = len(_snapshots(spark, events))
    assert wm is not None and stream_commits > 3

    results = run_maintenance(spark, catalog, _later(), Policy(snapshot_days=0))

    ev, sp = results
    assert (ev.table, sp.table) == (EVENTS, SPEND)
    assert ev.rewritten_files == ev.before.data_files > 1 and ev.added_files == 1
    assert ev.after.data_files == 1
    assert ev.compactions_checked == 1
    assert m.table_checksum(spark, events) == before and ev.rows == before.rows
    # Everything older than the newest stream commit is gone; it and the compaction stay.
    assert ev.watermark == wm == watermark_head(spark, events)
    kept = _snapshots(spark, events)
    assert kept[0][0] == wm.snapshot_id and len(kept) < stream_commits
    assert {op for _, op in kept[1:]} == {"replace"}
    # The small files stay: the kept watermark snapshot still references them. They go once a
    # later window's commits make another snapshot the newest stream commit.
    assert ev.deleted_data_files == 0
    assert ev.after.all_data_files == ev.before.data_files + 1
    # spend_by_minute has no watermark: the plain rule. Only the compaction and the manifest
    # rewrite are left, both committed after `now`.
    assert sp.watermark is None and sp.after.snapshots == 2
    assert sp.before.snapshots > 2 and sp.after.data_files < sp.before.data_files
    assert sp.after.all_data_files == sp.after.data_files
    # The day still proves against bronze, and the stream still finds its watermark.
    assert check_day(spark, catalog, spec, DAY).ok
    assert latest_watermark(spark, events) == wm.value
    for r in results:
        assert set(r.times.seconds) >= {"measure", "compact", "manifests", "expire", "orphans"}


def test_bronzes_expiry_rule_would_have_lost_the_watermark(spark, streamed_day):
    """Why the stream's expiry differs: after a compaction, `retain_last => 1` keeps the
    compaction's snapshot, which has no watermark."""
    catalog, _ = streamed_day
    events = table_ident(catalog, EVENTS)
    assert latest_watermark(spark, events) is not None
    spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{events}',"
        " options => map('min-input-files', '2'))"
    ).collect()
    later = _later().strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(
        f"CALL {catalog}.system.expire_snapshots(table => '{events}',"
        f" older_than => TIMESTAMP '{later}', retain_last => 1)"
    ).collect()
    spark.sql(f"REFRESH TABLE {events}")
    assert latest_watermark(spark, events) is None


def test_the_next_window_carries_the_watermark_on(
    spark, spec, landing_root, streamed_day, tmp_path
):
    catalog, topic = streamed_day
    events = table_ident(catalog, EVENTS)
    wm = watermark_head(spark, events)
    run_maintenance(spark, catalog, _later(), Policy(snapshot_days=0))

    # A new window: a new checkpoint, so a new query id, batch ids from 0 again.
    rows = sm.landing_day(topic, landing_root, PLATFORM, DAYS[1])
    writer = StreamWriter(catalog, spec, "run-2", query_id="q2")
    result = writer.process(sm.static_batch(spark, rows, tmp_path / "next.parquet"), 0)
    assert result.appended and result.watermark_before == wm.value


def test_recent_snapshots_are_kept_by_age_too(spark, streamed_day):
    catalog, _ = streamed_day
    events = table_ident(catalog, EVENTS)
    stream_commits = len(_snapshots(spark, events))
    result = maintain_table(spark, catalog, EVENTS, datetime.now(UTC), Policy())  # 7 days
    assert result.deleted_data_files == 0
    # The compaction and the manifest rewrite added one each; none expired.
    assert result.after.snapshots == stream_commits + 2


def test_a_compaction_that_changed_data_fails_and_so_does_its_retry(spark, streamed_day):
    catalog, _ = streamed_day
    events = table_ident(catalog, EVENTS)
    real = m.table_checksum

    def tampered(spark, ident, snapshot_id=None):
        fp = real(spark, ident, snapshot_id)
        if snapshot_id is None:
            return fp
        op = spark.sql(
            f"SELECT operation FROM {ident}.snapshots WHERE snapshot_id = {snapshot_id}"
        ).first()[0]
        return m.Fingerprint(fp.rows, fp.checksum + 1) if op == "replace" else fp

    mp = pytest.MonkeyPatch()
    mp.setattr(m, "table_checksum", tampered)
    try:
        with pytest.raises(m.MaintenanceChangedData, match="compaction"):
            maintain_table(spark, catalog, EVENTS, _later(), Policy(snapshot_days=0))
        # The retry finds nothing left to compact, but the compaction is still on record.
        with pytest.raises(m.MaintenanceChangedData, match="compaction"):
            maintain_table(spark, catalog, EVENTS, _later(), Policy(snapshot_days=0))
    finally:
        mp.undo()
    assert watermark_head(spark, events) is not None  # it stopped before expiry


def test_a_stream_commit_during_maintenance_fails_it(
    spark, spec, landing_root, streamed_day, tmp_path
):
    """Glue's one-run limit prevents this; the watermark guard would still catch it."""
    catalog, topic = streamed_day
    rows = sm.landing_day(topic, landing_root, PLATFORM, DAYS[1])[:5]
    batch = sm.static_batch(spark, rows, tmp_path / "intruder.parquet")
    real = m.check_compactions

    def with_a_commit(spark, ident):
        StreamWriter(catalog, spec, "run-x", query_id="qx").process(batch, 0)
        return real(spark, ident)

    mp = pytest.MonkeyPatch()
    mp.setattr(m, "check_compactions", with_a_commit)
    try:
        with pytest.raises(m.MaintenanceChangedData, match="watermark|rows"):
            maintain_table(spark, catalog, EVENTS, _later(), Policy(snapshot_days=0))
    finally:
        mp.undo()


def test_full_verification_checksums_both_tables(spark, streamed_day):
    catalog, _ = streamed_day
    results = run_maintenance(spark, catalog, _later(), Policy(verify="full", parallel=1))
    for r in results:
        assert r.fingerprint == m.table_checksum(spark, table_ident(catalog, r.table)), r.table
        assert r.fingerprint.rows == r.rows


def test_old_orphans_are_removed_and_young_ones_kept(spark, streamed_day):
    catalog, _ = streamed_day
    events = table_ident(catalog, EVENTS)
    data_file = spark.sql(f"SELECT file_path FROM {events}.data_files LIMIT 1").first()[0]
    data_dir = Path(data_file.removeprefix("file:")).parent
    old, young = data_dir / "stray-old.parquet", data_dir / "stray-young.parquet"
    for f in (old, young):
        f.write_bytes(b"not referenced by any snapshot")
    ten_days_ago = time.time() - 10 * 86400
    os.utime(old, (ten_days_ago, ten_days_ago))

    result = maintain_table(spark, catalog, EVENTS, datetime.now(UTC), Policy())

    assert result.orphans_removed == 1
    assert not old.exists() and young.exists()


def test_policy_refuses_bad_settings():
    with pytest.raises(ValueError, match="orphan_days"):
        Policy(orphan_days=0)
    with pytest.raises(ValueError, match="snapshot_days"):
        Policy(snapshot_days=-1)
    with pytest.raises(ValueError, match="verify"):
        Policy(verify="some")
    with pytest.raises(ValueError, match="parallel"):
        Policy(parallel=0)


def test_stream_entry_takes_the_maintain_mode():
    entry = (Path(__file__).resolve().parents[1] / "glue" / "stream_entry.py").read_text()
    assert '"maintain"' in entry and "run_maintenance(spark, CATALOG" in entry
