"""Replay landing days of `transactions` to Kafka: `sim stream` (streaming design D3, D4; ADR 0030).

The producer replays what landed; it never generates. For each landing day D it reads
`<landing>/<platform>/transactions/dt=D/*.parquet` (a local path or `s3://`), orders the rows by
`updated_at` then `id`, and publishes one JSON message per row:

- key: the transaction `id` (all of a transaction's events land on one partition, in order);
- value: the landing row's columns as they are (so both `merchant_name` and
  `merchant_descriptor`, whichever the day has), plus `_landing_date` and `_event_seq`;
- timestamp: `updated_at` (event time), in milliseconds as Kafka stores it.

JSON encoding: timestamps as ISO 8601 UTC strings with microseconds and a `Z`
(`2026-10-30T19:43:49.214501Z`), decimals as strings (`"50.41"`, so no JSON parser can turn money
into a float), dates as `YYYY-MM-DD`, nulls as `null`. Spark's `from_json` reads all three
exactly into `timestamp`, `decimal(18,2)` and `date`.

Pacing runs on a replay clock: each row's release time is `max(updated_at, D 00:00)`, plus a
shuffle delay for a seeded share of rows, and the wall-clock gap between two releases is their
event-time gap divided by `speed`. The clamp to D's midnight matters: about 1% of a landing day
are late rows from 1-5 days earlier (ADR 0008), and pacing on their raw `updated_at` would turn
"a day in a minute" into up to six minutes of waiting for nothing. Clamped, the late rows go out
at the start of their landing day, which is when the batch path sees them too.

`_event_seq` is the row's position in the day's publish order (from 0), so with a shuffle a
late event has a smaller `updated_at` than an event with a smaller `_event_seq`.

The Kafka client sits behind `Sink`, so tests use a fake and need no broker. Phase 5 adds a
second sink, `PubSubSink` (D4): the same messages to a Pub/Sub topic, as plain Avro.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Protocol

import numpy as np
import polars as pl
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from expense_sim.rng import RunRng

TABLE = "transactions"
DEFAULT_TOPIC = "lhs.transactions.v1"  # JSON (ADR 0030); Avro is v2 (expense_sim.avro, ADR 0041)
TOPICS = {"json": DEFAULT_TOPIC, "avro": "lhs.transactions.v2"}
PUBSUB_TOPIC = "lhs-transactions"  # phase 5 (D4), created by terraform/gcp
DEFAULT_PARTITIONS = 6
DEFAULT_SPEED = 1440.0  # a day in a minute
DEFAULT_SHUFFLE_SHARE = 0.1
# Messages carry event time (`updated_at`, months or years old in a replay), and time-based
# retention compares a segment's newest timestamp with the broker's clock: with the default 7
# days, the broker deletes a replayed day within minutes of receiving it (seen on the local
# broker in slice 2). The topic lives only as long as a window's cluster, so unlimited retention
# costs nothing; MSK Serverless allows -1.
TOPIC_CONFIG = {"retention.ms": "-1"}
_TS_FORMAT = "%Y-%m-%dT%H:%M:%S%.6fZ"
_MAX_IDLE_SLICE_S = 1.0  # while pacing, serve the client (callbacks, token refresh) this often


# ---------------------------------------------------------------- reading landing


def read_landing_day(landing: str, platform: str, day: date) -> pl.DataFrame | None:
    """One landing day of `transactions`, or None when the day has no landing folder.

    `landing` is the landing root, a local path or `s3://bucket[/prefix]`. Files are read in name
    order, so the row order (and with it the seeded shuffle) is the same on every run.
    """
    fs, base = pafs.FileSystem.from_uri(_as_uri(landing))
    folder = f"{base.rstrip('/')}/{platform}/{TABLE}/dt={day.isoformat()}"
    infos = fs.get_file_info(pafs.FileSelector(folder, allow_not_found=True))
    files = sorted(i.path for i in infos if i.is_file and i.path.endswith(".parquet"))
    if not files:
        return None
    return pl.concat([pl.from_arrow(pq.read_table(f, filesystem=fs)) for f in files])


def _as_uri(landing: str) -> str:
    if "://" in landing:
        return landing
    return Path(landing).resolve().as_uri()


# ---------------------------------------------------------------- the replay plan


def replay_order(
    df: pl.DataFrame,
    day: date,
    rng: np.random.Generator | None = None,
    shuffle_seconds: float = 0.0,
    shuffle_share: float = DEFAULT_SHUFFLE_SHARE,
) -> pl.DataFrame:
    """The day's rows in publish order, with `_release_us` (replay clock) and `_event_seq`.

    Without a shuffle the order is `updated_at` then `id`. With `shuffle_seconds` S > 0, a share
    `shuffle_share` of the rows (drawn from `rng`) is released up to S event-time seconds later,
    so it arrives after events that happened after it. The draws are made over the rows in their
    unshuffled order, a fixed number per row, so the same seed gives the same replay.
    """
    midnight_us = _epoch_us(day)
    out = df.sort(["updated_at", "id"], maintain_order=True).with_columns(
        _release_us=pl.max_horizontal(pl.col("updated_at").dt.epoch("us"), pl.lit(midnight_us))
    )
    if shuffle_seconds > 0 and out.height:
        if rng is None:
            raise ValueError("a shuffle needs a seeded generator")
        n = out.height
        chosen = rng.random(n) < shuffle_share
        delay_us = rng.integers(1, int(shuffle_seconds * 1_000_000) + 1, size=n)
        out = out.with_columns(
            pl.col("_release_us") + pl.Series(np.where(chosen, delay_us, 0), dtype=pl.Int64)
        ).sort("_release_us", maintain_order=True)
    return out.with_columns(_event_seq=pl.int_range(pl.len(), dtype=pl.Int64))


def shuffle_rng(seed: int, day: date) -> np.random.Generator:
    """Keyed by day (ADR 0002), so replaying one day alone shuffles it as a range replay does."""
    return RunRng(seed).for_key("stream_shuffle", TABLE, day.toordinal())


def _epoch_us(day: date) -> int:
    return (day - date(1970, 1, 1)).days * 86_400_000_000


# ---------------------------------------------------------------- messages


@dataclass(frozen=True)
class Message:
    key: bytes
    value: bytes
    timestamp_ms: int | None  # updated_at; None when the row has none
    release_us: int


class ValueEncoder(Protocol):
    """Turns ordered landing rows (with `_event_seq`) into message values, one per row."""

    def values(self, rows: pl.DataFrame, day: date) -> list[bytes]: ...


class JsonEncoder:
    """v1's values (ADR 0030): vectorized JSON, no per-row code."""

    def values(self, rows: pl.DataFrame, day: date) -> list[bytes]:
        data_cols = [c for c in rows.columns if c != "_event_seq"]
        as_json = rows.select(
            *[_json_ready(c, rows.schema[c]) for c in data_cols],
            pl.lit(day.isoformat()).alias("_landing_date"),
            pl.col("_event_seq"),
        )
        return [line.encode() for line in as_json.write_ndjson().splitlines()]


def encode(ordered: pl.DataFrame, day: date, encoder: ValueEncoder | None = None) -> list[Message]:
    """Messages for rows from `replay_order`, in that order; JSON (v1) unless `encoder` says."""
    if not ordered.height:
        return []
    lines = (encoder or JsonEncoder()).values(ordered.drop("_release_us"), day)
    keys = ordered["id"].to_list()
    stamps = ordered["updated_at"].dt.epoch("ms").to_list()
    releases = ordered["_release_us"].to_list()
    return [
        Message(k.encode(), v, ts, r)
        for k, v, ts, r in zip(keys, lines, stamps, releases, strict=True)
    ]


def _json_ready(name: str, dtype: pl.DataType) -> pl.Expr:
    col = pl.col(name)
    if isinstance(dtype, pl.Datetime):
        if dtype.time_zone not in (None, "UTC"):
            raise ValueError(f"{name}: timestamps must be UTC, got {dtype.time_zone}")
        return col.dt.strftime(_TS_FORMAT)
    if isinstance(dtype, pl.Decimal | pl.Date):
        return col.cast(pl.String)
    return col


# ---------------------------------------------------------------- pacing


class Pacer:
    """Holds each message back until its release time, at `speed` times event time.

    The first release starts the clock; later ones wait until `start + (release - first) /
    speed`, measured against the start, not the last message, so sleep overshoot never adds up.
    `speed` 0 means no waiting. `clock`, `sleep` and `idle` are injected for tests; `idle` runs
    between slices of a long wait (the Kafka client serves callbacks and token refresh there).
    """

    def __init__(
        self,
        speed: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        idle: Callable[[], None] = lambda: None,
    ) -> None:
        if speed < 0:
            raise ValueError("speed must be >= 0")
        self.speed = speed
        self.clock, self.sleep, self.idle = clock, sleep, idle
        self._origin: tuple[int, float] | None = None

    def wait_for(self, release_us: int) -> None:
        if self.speed == 0:
            return
        if self._origin is None:
            self._origin = (release_us, self.clock())
            return
        first_release, start = self._origin
        target = start + (release_us - first_release) / 1_000_000 / self.speed
        while (remaining := target - self.clock()) > 0:
            self.sleep(min(remaining, _MAX_IDLE_SLICE_S))
            self.idle()


# ---------------------------------------------------------------- the Kafka side


class Sink(Protocol):
    def ensure_topic(self, topic: str, partitions: int) -> str: ...

    def produce(self, topic: str, message: Message) -> None: ...

    def poll(self) -> None: ...

    def flush(self, timeout_s: float) -> int:
        """Wait for outstanding deliveries; return how many are still undelivered."""
        ...

    @property
    def failures(self) -> list[str]: ...


class KafkaSink:
    """confluent-kafka producer: idempotent, `acks=all`, IAM (OAUTHBEARER) or plaintext.

    `auth="iam"` signs with AWS's MSK signer from the caller's credentials (an ECS task role in
    AWS), so there is no secret anywhere (ADR 0009). `auth="plaintext"` is for the local
    single-broker Kafka in `simulator/kafka/`. A topic it creates gets `TOPIC_CONFIG`; an
    existing topic is left as it is. The partitioner is `murmur2_random`, the Java
    client's, so a key maps to the partition any Java or Spark producer would pick.
    """

    def __init__(self, bootstrap: str, auth: str = "iam", region: str = "us-west-2") -> None:
        from confluent_kafka import Producer

        self._config = _client_config(bootstrap, auth, region)
        self._producer = Producer(
            {
                **self._config,
                "enable.idempotence": True,
                "acks": "all",
                "partitioner": "murmur2_random",
                "linger.ms": 20,
            }
        )
        self._producer.poll(0)  # runs oauth_cb: the client has no token until the first poll
        self._failures: list[str] = []

    @property
    def failures(self) -> list[str]:
        return self._failures

    def ensure_topic(self, topic: str, partitions: int) -> str:
        from confluent_kafka import KafkaException
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient(self._config)
        admin.poll(5)
        new = NewTopic(topic, num_partitions=partitions, config=TOPIC_CONFIG)
        futures = admin.create_topics([new])
        try:
            futures[topic].result(timeout=60)
            return "created"
        except KafkaException as e:
            if e.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise
            return "exists"

    def produce(self, topic: str, message: Message) -> None:
        while True:
            try:
                self._producer.produce(
                    topic,
                    key=message.key,
                    value=message.value,
                    timestamp=message.timestamp_ms,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:  # local queue full: let deliveries drain, then retry
                self._producer.poll(0.5)

    def poll(self) -> None:
        self._producer.poll(0)

    def flush(self, timeout_s: float) -> int:
        return self._producer.flush(timeout_s)

    def _on_delivery(self, err: object, _msg: object) -> None:
        if err is not None:
            self._failures.append(str(err))


def _client_config(bootstrap: str, auth: str, region: str) -> dict[str, object]:
    if auth == "plaintext":
        return {"bootstrap.servers": bootstrap, "security.protocol": "PLAINTEXT"}
    if auth != "iam":
        raise ValueError(f"auth must be iam or plaintext, got {auth!r}")
    from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

    def oauth_cb(_config: str) -> tuple[str, float]:
        token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
        return token, expiry_ms / 1000

    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": oauth_cb,
    }


# ---------------------------------------------------------------- the Pub/Sub side


class PubSubSink:
    """Publishes to a Pub/Sub topic with a schema (phase 5 D4): plain Avro, id as an attribute.

    The topic, its schema and its encoding belong to Terraform (`terraform/gcp`), as the Glue
    registry's versions do on Kafka (ADR 0041): `ensure_topic` never creates anything. It checks
    that the topic exists, uses BINARY encoding, and that its schema's latest revision is this
    producer's own definition, so a stale contract fails before the first publish rather than at
    each message. Pub/Sub then validates every message at publish (INVALID_ARGUMENT if one doesn't
    match).

    Messages carry the transaction id as the `transaction_id` attribute (Kafka's key) and no
    ordering key: the landing tables are raw, so order doesn't matter there (D4). Event time is in
    the body (`updated_at`); Pub/Sub stamps its own `publish_time`.

    `event_time` is the event time again, in milliseconds since the epoch: the value Kafka's
    message timestamp carries (ADR 0030). Phase 5 slice 5 needs it (ADR 0053): Dataflow's Pub/Sub
    source takes an element's timestamp, and computes its watermark, only from an attribute, so
    without it a replay of a past day would be judged on publish time and arrive entirely late.
    The attribute must be on every message (the source can't place one without it), so a row
    with no `updated_at` carries its release time instead: its landing day's midnight, or later
    with a shuffle. Such a row has no event time in the body, and the aggregate leaves it out.

    Every message of one run also carries `replay_id`, the run's id. The client re-publishes a
    message after a transient error, and if the first attempt had in fact landed, Pub/Sub keeps
    both under two message ids. `replay_id` with `_event_seq` (the row's place in its day) names
    the message itself, so `gcp check` can tell such a copy, which it reports, from a second
    replay of the day, which it fails (D6). The caller chooses the id: it is not data, so it
    sits outside the seeded generators.

    Credentials are the caller's application-default credentials: no key (D2). `publisher` and
    `schemas` are injected in tests; otherwise the google-cloud-pubsub clients (`uv sync --extra
    gcp`) are imported here, so the simulator's default install doesn't need them.
    """

    def __init__(
        self,
        project: str,
        schema_json: str,
        replay_id: str,
        publisher: object | None = None,
        schemas: object | None = None,
    ) -> None:
        if publisher is None or schemas is None:
            try:
                from google.cloud import pubsub_v1
            except ImportError as e:  # pragma: no cover - depends on the install
                raise RuntimeError("--sink pubsub needs the gcp extra: uv sync --extra gcp") from e
            publisher = publisher or pubsub_v1.PublisherClient()
            schemas = schemas or pubsub_v1.SchemaServiceClient()
        self.project = project
        self.replay_id = replay_id
        self._schema = json.loads(schema_json)
        self._publisher = publisher
        self._schemas = schemas
        self._pending: list = []
        self._failures: list[str] = []

    @property
    def failures(self) -> list[str]:
        return self._failures

    def _path(self, topic: str) -> str:
        return f"projects/{self.project}/topics/{topic}"

    def ensure_topic(self, topic: str, partitions: int) -> str:
        """Check the topic Terraform made; `partitions` has no meaning on Pub/Sub."""
        t = self._publisher.get_topic(request={"topic": self._path(topic)})
        settings = t.schema_settings
        if not settings.schema:
            raise RuntimeError(f"topic {topic} has no schema: apply terraform/gcp")
        if _enum_name(settings.encoding) != "BINARY":
            raise RuntimeError(f"topic {topic} encodes {settings.encoding}, expected BINARY")
        # GetSchema's default view is FULL: the definition is in the answer.
        schema = self._schemas.get_schema(request={"name": settings.schema})
        if json.loads(schema.definition) != self._schema:
            raise RuntimeError(
                f"{settings.schema} (revision {schema.revision_id}) is not this producer's "
                "contract: regenerate the .avsc (sim avro-schema) and apply terraform/gcp"
            )
        return f"exists, schema {settings.schema.rsplit('/', 1)[-1]} @{schema.revision_id}"

    def produce(self, topic: str, message: Message) -> None:
        self._pending.append(
            self._publisher.publish(
                self._path(topic),
                message.value,
                transaction_id=message.key.decode(),
                replay_id=self.replay_id,
                event_time=str(event_time_ms(message)),
            )
        )

    def poll(self) -> None:
        """The client publishes from its own threads; nothing to serve here."""

    def flush(self, timeout_s: float) -> int:
        """Wait for every publish; failures (INVALID_ARGUMENT included) go to `failures`."""
        deadline = time.monotonic() + timeout_s
        undelivered = 0
        for future in self._pending:
            try:
                err = future.exception(timeout=max(0.0, deadline - time.monotonic()))
            except TimeoutError:
                undelivered += 1
                continue
            if err is not None:
                self._failures.append(str(err))
        self._pending = []
        return undelivered


def event_time_ms(message: Message) -> int:
    """`updated_at` in ms (Kafka's timestamp); the release time when the row has none."""
    if message.timestamp_ms is not None:
        return message.timestamp_ms
    return message.release_us // 1000


def _enum_name(value: object) -> str:
    return getattr(value, "name", str(value))


# ---------------------------------------------------------------- the replay


@dataclass
class DayResult:
    day: date
    messages: int  # 0 with found=False: the day has no landing folder
    found: bool


@dataclass
class StreamSummary:
    days: list[DayResult] = field(default_factory=list)
    undelivered: int = 0
    failures: list[str] = field(default_factory=list)
    seconds: float = 0.0

    @property
    def messages(self) -> int:
        return sum(d.messages for d in self.days)

    @property
    def delivered(self) -> int:
        return self.messages - len(self.failures) - self.undelivered


def days_between(first: date, last: date) -> list[date]:
    if last < first:
        raise ValueError(f"--to {last} is before --from {first}")
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def stream_days(
    sink: Sink,
    landing: str,
    platform: str,
    days: Iterable[date],
    *,
    topic: str = DEFAULT_TOPIC,
    seed: int = 0,
    speed: float = DEFAULT_SPEED,
    shuffle_seconds: float = 0.0,
    shuffle_share: float = DEFAULT_SHUFFLE_SHARE,
    pacer: Pacer | None = None,
    encoder: ValueEncoder | None = None,
    on_day: Callable[[DayResult], None] = lambda _r: None,
    flush_timeout_s: float = 60.0,
) -> StreamSummary:
    """Publish the landing days in order on one continuous replay clock; flush at the end.

    The topic must exist (`Sink.ensure_topic`; the CLI calls it first).
    """
    pacer = pacer or Pacer(speed, idle=sink.poll)
    summary = StreamSummary()
    started = time.perf_counter()
    for day in days:
        df = read_landing_day(landing, platform, day)
        if df is None:
            result = DayResult(day, 0, found=False)
        else:
            rng = shuffle_rng(seed, day) if shuffle_seconds > 0 else None
            ordered = replay_order(df, day, rng, shuffle_seconds, shuffle_share)
            messages = encode(ordered, day, encoder)
            for m in messages:
                pacer.wait_for(m.release_us)
                sink.produce(topic, m)
                sink.poll()
            result = DayResult(day, len(messages), found=True)
        summary.days.append(result)
        on_day(result)
    summary.undelivered = sink.flush(flush_timeout_s)
    summary.failures = list(sink.failures)
    summary.seconds = time.perf_counter() - started
    return summary
