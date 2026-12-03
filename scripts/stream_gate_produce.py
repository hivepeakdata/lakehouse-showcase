"""Slice 1 gate producer (docs/streaming-design.md, slice 1): publish N small JSON messages to MSK
Serverless with IAM authentication, creating the topic if it doesn't exist.

Runs as the lhs-stream-producer ECS task (the bootstrap address is in LHS_KAFKA_BOOTSTRAP, set by
Terraform while a window is open):

    uv run --project simulator python scripts/stream_gate_produce.py --count 1000

Not the slice 2 producer (`sim stream`, which replays landing days); kept for the record.
Message value: {"seq": n, "sent_at": "<UTC ISO time>", "note": "gate"}, key: str(n).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime

from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic


def kafka_config(bootstrap: str, region: str) -> dict[str, object]:
    def oauth_cb(_config: str) -> tuple[str, float]:
        token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
        return token, expiry_ms / 1000

    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": oauth_cb,
    }


def ensure_topic(config: dict[str, object], topic: str, partitions: int) -> None:
    admin = AdminClient(config)
    admin.poll(5)  # runs oauth_cb: the client has no token until the first poll
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions)])
    try:
        futures[topic].result(timeout=60)
        print(f"created topic {topic} ({partitions} partitions)", flush=True)
    except KafkaException as e:
        if e.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise
        print(f"topic {topic} exists", flush=True)


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(prog="stream_gate_produce")
    p.add_argument("--bootstrap", default=os.environ.get("LHS_KAFKA_BOOTSTRAP", "none"))
    p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-west-2"))
    p.add_argument("--topic", default="lhs.gate.v1")
    p.add_argument("--partitions", type=int, default=6)
    p.add_argument("--count", type=int, default=1000)
    args = p.parse_args(argv)
    if args.bootstrap == "none":
        p.error("no streaming window is open (LHS_KAFKA_BOOTSTRAP is none)")

    config = kafka_config(args.bootstrap, args.region)
    ensure_topic(config, args.topic, args.partitions)

    producer = Producer({**config, "enable.idempotence": True, "acks": "all"})
    producer.poll(5)
    failed: list[str] = []

    def on_delivery(err: object, msg: object) -> None:
        if err is not None:
            failed.append(str(err))

    start = time.perf_counter()
    for n in range(args.count):
        value = {"seq": n, "sent_at": datetime.now(UTC).isoformat(), "note": "gate"}
        producer.produce(
            args.topic, key=str(n), value=json.dumps(value), on_delivery=on_delivery
        )
        producer.poll(0)
    remaining = producer.flush(60)
    seconds = time.perf_counter() - start

    delivered = args.count - len(failed) - remaining
    print(
        f"stream_gate_produce: {delivered}/{args.count} delivered to {args.topic} "
        f"in {seconds:.1f} s; {len(failed)} failed, {remaining} undelivered",
        flush=True,
    )
    for err in failed[:5]:
        print(f"  delivery error: {err}", file=sys.stderr)
    return 0 if delivered == args.count else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
