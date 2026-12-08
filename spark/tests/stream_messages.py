"""Kafka-shaped rows for the streaming tests, built by the producer's own code (ADR 0030).

`sim stream` (the simulator, a dev dependency) orders a landing day and encodes each row as the
JSON message it would publish; here those messages get a partition (a hash of the key) and
per-partition offsets, as Kafka would assign, and go to parquet files with the columns of
Spark's Kafka source. A file source reading one file per trigger then plays the role of Kafka:
one file, one micro-batch. No broker, no network.
"""

from __future__ import annotations

import json
import os
import zlib
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from expense_sim import stream as st

TOPIC = st.DEFAULT_TOPIC
PARTITIONS = st.DEFAULT_PARTITIONS
KAFKA_DDL = (
    "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
)
_ARROW = pa.schema(
    [
        ("key", pa.binary()),
        ("value", pa.binary()),
        ("topic", pa.string()),
        ("partition", pa.int32()),
        ("offset", pa.int64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass(frozen=True)
class KafkaRow:
    key: bytes | None
    value: bytes | None
    partition: int
    offset: int
    timestamp_ms: int
    topic: str = TOPIC


class Topic:
    """Assigns partitions and offsets the way a broker would, across days and batches."""

    def __init__(self, name: str = TOPIC) -> None:
        self.name = name
        self._next: dict[int, int] = defaultdict(int)

    def publish(self, key: bytes | None, value: bytes | None, timestamp_ms: int) -> KafkaRow:
        partition = zlib.crc32(key or b"") % PARTITIONS
        offset = self._next[partition]
        self._next[partition] += 1
        return KafkaRow(key, value, partition, offset, timestamp_ms, self.name)


def landing_day(
    topic: Topic, landing: Path, platform: str, day: date, encoder: st.ValueEncoder | None = None
) -> list[KafkaRow]:
    """The day's messages as `sim stream` encodes them: JSON (v1), or `encoder`'s (Avro, v2)."""
    df = st.read_landing_day(str(landing), platform, day)
    assert df is not None, f"no landing folder for {day}"
    return [
        topic.publish(m.key, m.value, m.timestamp_ms)
        for m in st.encode(st.replay_order(df, day), day, encoder)
    ]


def chunks(rows: list[KafkaRow], size: int) -> list[list[KafkaRow]]:
    return [rows[i : i + size] for i in range(0, len(rows), size)]


def write_batch(rows: list[KafkaRow], path: Path, mtime: float | None = None) -> Path:
    table = pa.Table.from_pylist(
        [
            {
                "key": r.key,
                "value": r.value,
                "topic": r.topic,
                "partition": r.partition,
                "offset": r.offset,
                "timestamp": datetime.fromtimestamp(r.timestamp_ms / 1000, UTC),
            }
            for r in rows
        ],
        schema=_ARROW,
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    if mtime is not None:  # the file source takes files in modification-time order
        os.utime(path, (mtime, mtime))
    return path


def static_batch(spark, rows: list[KafkaRow], path: Path):
    """A batch as `foreachBatch` would see it, for calling `StreamWriter.process` directly."""
    return spark.read.schema(KAFKA_DDL).parquet(str(write_batch(rows, path)))


# ---------------------------------------------------------------- synthetic events


def template(landing: Path, platform: str, day: date) -> dict:
    """A real message value from the landing day, to vary in the watermark tests."""
    df = st.read_landing_day(str(landing), platform, day)
    msg = st.encode(st.replay_order(df, day), day)[0]
    return json.loads(msg.value)


def event(
    topic: Topic, base: dict, at: datetime, amount: str = "10.00", **changes: object
) -> KafkaRow:
    """A message like `base` whose event time is `at`, with a fresh id."""
    value = dict(base, updated_at=at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), amount=amount)
    value.update(changes)
    value["id"] = f"{value['id'][:24]}{topic_counter(topic):012d}"
    ts = int(at.replace(tzinfo=UTC).timestamp() * 1000)
    return topic.publish(value["id"].encode(), json.dumps(value).encode(), ts)


def topic_counter(topic: Topic) -> int:
    return sum(topic._next.values())


def raw(topic: Topic, value: str | None, key: bytes = b"k") -> KafkaRow:
    return topic.publish(key, None if value is None else value.encode(), 0)


def at(day: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day) + timedelta(hours=hh, minutes=mm, seconds=ss)
