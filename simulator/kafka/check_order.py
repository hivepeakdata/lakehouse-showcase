"""Read a replayed landing day back from the local Kafka and check it arrived in event-time order.

Slice 2's end-to-end check (streaming design, build slice 2), against the docker compose broker in
this folder; not part of pytest. For the day's messages (by `_landing_date`) it checks:

- the count equals the landing day's rows (when --landing is given);
- within each partition, in offset order, `_event_seq` increases and so does (`updated_at`, `id`)
  (without a shuffle; with one, it reports how many events arrived behind a later one instead);
- every message's key is its `id` and its Kafka timestamp is its `updated_at`;
- all of a transaction's messages are on one partition.

    uv run python kafka/check_order.py --bootstrap 127.0.0.1:9092 --day 2026-10-15 \
        --landing output/landing
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from collections import defaultdict
from datetime import UTC, date, datetime

from confluent_kafka import Consumer, TopicPartition

from expense_sim import stream as st


def ts_ms(value: str) -> int:
    t = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)
    return int(t.timestamp() * 1_000_000) // 1000


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(prog="check_order")
    p.add_argument("--bootstrap", default="127.0.0.1:9092")
    p.add_argument("--topic", default=st.DEFAULT_TOPIC)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--landing", help="landing root, to compare the count with the landing day")
    p.add_argument("--shuffled", action="store_true", help="the replay used --shuffle-seconds")
    args = p.parse_args(argv)

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": f"check-order-{uuid.uuid4()}",  # a throwaway group, never committed
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    meta = consumer.list_topics(args.topic, timeout=10).topics[args.topic]
    parts = sorted(meta.partitions)
    ends = {}
    for n in parts:
        _, high = consumer.get_watermark_offsets(TopicPartition(args.topic, n), timeout=10)
        ends[n] = high
    consumer.assign([TopicPartition(args.topic, n, 0) for n in parts])

    by_partition: dict[int, list[tuple[int, dict, bytes, int]]] = defaultdict(list)
    remaining = {n for n in parts if ends[n] > 0}
    while remaining:
        msg = consumer.poll(5)
        if msg is None:
            break
        if msg.error():
            raise RuntimeError(msg.error())
        value = json.loads(msg.value())
        if value["_landing_date"] == args.day.isoformat():
            by_partition[msg.partition()].append(
                (msg.offset(), value, msg.key(), msg.timestamp()[1])
            )
        if msg.offset() + 1 >= ends[msg.partition()]:
            remaining.discard(msg.partition())
    consumer.close()

    problems: list[str] = []
    total = sum(len(v) for v in by_partition.values())
    behind = 0
    partitions_of: dict[str, set[int]] = defaultdict(set)
    for n, rows in sorted(by_partition.items()):
        rows.sort(key=lambda r: r[0])
        seqs = [r[1]["_event_seq"] for r in rows]
        if seqs != sorted(seqs) or len(set(seqs)) != len(seqs):
            problems.append(f"partition {n}: _event_seq not increasing")
        order = [(r[1]["updated_at"], r[1]["id"]) for r in rows]
        behind += sum(b < a for a, b in zip(order, order[1:], strict=False))
        for _, v, key, stamp in rows:
            partitions_of[v["id"]].add(n)
            if key != v["id"].encode():
                problems.append(f"partition {n}: key {key!r} is not id {v['id']}")
            if stamp != ts_ms(v["updated_at"]):
                problems.append(f"partition {n}: timestamp {stamp} is not updated_at")
        print(f"  partition {n}: {len(rows):>5} messages")
    split = [i for i, ps in partitions_of.items() if len(ps) > 1]
    if split:
        problems.append(f"{len(split)} transactions on more than one partition")
    if behind and not args.shuffled:
        problems.append(f"{behind} messages behind an earlier event in their partition")
    if args.landing:
        df = st.read_landing_day(args.landing, "expense_product", args.day)
        expected = 0 if df is None else df.height
        if total != expected:
            problems.append(f"{total} messages for {args.day}, landing has {expected} rows")

    print(
        f"check_order {args.day}: {total} messages on {len(by_partition)} partitions, "
        f"{len(partitions_of)} transactions, {behind} behind a later event"
    )
    for problem in problems[:10]:
        print(f"  FAIL {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
