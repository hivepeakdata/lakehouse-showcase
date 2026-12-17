"""`sim stream` (streaming slice 2; ADR 0030): replaying landing days with a fake Kafka sink.

Uses the session's scale-0.01 run. No broker, no network: the producer talks to `FakeSink`, and
pacing runs on a fake clock whose `sleep` only moves the clock.
"""

from __future__ import annotations

import json
import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from typer.testing import CliRunner

from expense_sim import cli
from expense_sim import stream as st

from .conftest import PLATFORM, Run

DAY = date(2026, 10, 15)
BEFORE_RENAME, RENAME = date(2024, 6, 30), date(2024, 7, 1)
MIDNIGHT_US = st._epoch_us(DAY)


class FakeSink:
    def __init__(self) -> None:
        self.sent: list[tuple[str, st.Message]] = []
        self.topics: dict[str, int] = {}
        self.polls = 0
        self.failures: list[str] = []

    def ensure_topic(self, topic: str, partitions: int) -> str:
        state = "exists" if topic in self.topics else "created"
        self.topics.setdefault(topic, partitions)
        return state

    def produce(self, topic: str, message: st.Message) -> None:
        self.sent.append((topic, message))

    def poll(self) -> None:
        self.polls += 1

    def flush(self, timeout_s: float) -> int:
        return 0

    @property
    def messages(self) -> list[st.Message]:
        return [m for _, m in self.sent]

    @property
    def values(self) -> list[dict]:
        return [json.loads(m.value) for m in self.messages]


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def replay(run: Run, days: list[date], speed: float = 0, **kw) -> tuple[FakeSink, st.StreamSummary]:
    sink = FakeSink()
    summary = st.stream_days(sink, str(run.landing), PLATFORM, days, speed=speed, seed=42, **kw)
    return sink, summary


def landing_day(run: Run, day: date):
    df = st.read_landing_day(str(run.landing), PLATFORM, day)
    assert df is not None and df.height > 0
    return df


def ts(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


# ---------------------------------------------------------------- order, keys, timestamps


def test_one_message_per_landing_row_in_updated_at_then_id_order(run: Run):
    df = landing_day(run, DAY)
    sink, summary = replay(run, [DAY])
    assert summary.messages == summary.delivered == df.height == len(sink.sent)
    assert {t for t, _ in sink.sent} == {st.DEFAULT_TOPIC}
    order = [(ts(v["updated_at"]), v["id"]) for v in sink.values]
    assert order == sorted(order)
    assert [v["_event_seq"] for v in sink.values] == list(range(df.height))


def test_key_is_the_transaction_id_and_timestamp_is_updated_at(run: Run):
    sink, _ = replay(run, [DAY])
    for m, v in zip(sink.messages, sink.values, strict=True):
        assert m.key == v["id"].encode()
        assert m.timestamp_ms == int(ts(v["updated_at"]).timestamp() * 1000)
    # A transaction's insert and its later update share a key, so they share a partition.
    ids = Counter(m.key for m in sink.messages)
    assert max(ids.values()) >= 2


# ---------------------------------------------------------------- the value


def test_value_is_the_landing_row_plus_landing_date_and_event_seq(run: Run):
    df = landing_day(run, DAY)
    sink, _ = replay(run, [DAY])
    expected = df.columns + ["_landing_date", "_event_seq"]
    assert all(list(v) == expected for v in sink.values)
    assert {v["_landing_date"] for v in sink.values} == {DAY.isoformat()}
    # Values survive the trip exactly: decimals as strings, timestamps to the microsecond.
    rows = {(r["id"], r["updated_at"], r["_op"]): r for r in df.to_dicts()}
    for v in sink.values:
        row = rows[(v["id"], ts(v["updated_at"]), v["_op"])]
        assert Decimal(v["amount"]) == row["amount"]
        assert ts(v["_extracted_at"]) == row["_extracted_at"]
        assert v["transaction_date"] == row["transaction_date"].isoformat()
        assert v["merchant_id"] == row["merchant_id"]
        cleared = v["cleared_at"]
        assert (None if cleared is None else ts(cleared)) == row["cleared_at"]


@pytest.mark.parametrize(
    ("day", "present", "absent"),
    [
        (BEFORE_RENAME, "merchant_name", "merchant_descriptor"),
        (RENAME, "merchant_descriptor", "merchant_name"),
    ],
)
def test_merchant_column_is_whatever_the_landing_day_has(run: Run, day, present, absent):
    sink, _ = replay(run, [day])
    assert sink.values
    assert all(present in v and absent not in v for v in sink.values)


def test_no_landing_folder_publishes_nothing_and_does_not_stop_the_replay(run: Run, tmp_path):
    missing = date(2030, 1, 1)
    sink, summary = replay(run, [missing, DAY])
    assert [(d.day, d.found) for d in summary.days] == [(missing, False), (DAY, True)]
    assert summary.days[0].messages == 0
    assert len(sink.sent) == summary.days[1].messages > 0
    empty_sink = FakeSink()
    s = st.stream_days(empty_sink, str(tmp_path), PLATFORM, [DAY], speed=0)
    assert (s.messages, empty_sink.sent) == (0, [])


# ---------------------------------------------------------------- pacing


def paced(run: Run, days: list[date], speed: float, **kw) -> tuple[FakeSink, FakeClock]:
    clock = FakeClock()
    sink = FakeSink()
    pacer = st.Pacer(speed, clock=clock.clock, sleep=clock.sleep, idle=sink.poll)
    st.stream_days(sink, str(run.landing), PLATFORM, days, pacer=pacer, seed=42, **kw)
    return sink, clock


def test_speed_divides_event_time_gaps(run: Run):
    sink, clock = paced(run, [DAY], speed=1440)
    releases = [m.release_us for m in sink.messages]
    span_s = (releases[-1] - releases[0]) / 1e6
    assert clock.now - 1000.0 == pytest.approx(span_s / 1440, abs=1e-6)
    assert clock.now - 1000.0 <= 60  # a day in a minute
    assert max(clock.sleeps) <= 1.0  # long waits are sliced so the client is served
    assert sink.polls >= len(clock.sleeps)


def test_late_rows_go_out_at_the_start_of_their_landing_day(run: Run):
    df = landing_day(run, DAY)
    n_late = df.filter(df["updated_at"].dt.date() < DAY).height
    assert n_late > 0
    sink, clock = paced(run, [DAY], speed=1440)
    releases = [m.release_us for m in sink.messages]
    assert releases[:n_late] == [MIDNIGHT_US] * n_late
    assert releases[n_late] >= MIDNIGHT_US


def test_one_replay_clock_across_days(run: Run):
    days = [DAY, date(2026, 10, 16)]
    sink, clock = paced(run, days, speed=1440)
    releases = [m.release_us for m in sink.messages]
    assert clock.now - 1000.0 == pytest.approx((releases[-1] - releases[0]) / 1e6 / 1440, 1e-9)


def test_speed_zero_never_sleeps(run: Run):
    _, clock = paced(run, [DAY], speed=0)
    assert clock.sleeps == []


def test_pacer_measures_from_the_start_so_overshoot_does_not_add_up():
    clock = FakeClock()

    def oversleep(s: float) -> None:
        clock.sleep(s + 0.01)

    pacer = st.Pacer(10, clock=clock.clock, sleep=oversleep)
    for k in range(5):
        pacer.wait_for(k * 1_000_000)  # one event-second apart, 0.1 s at speed 10
    assert clock.now - 1000.0 == pytest.approx(0.4 + 0.01, abs=1e-9)


# ---------------------------------------------------------------- the seeded shuffle


def shuffled(run: Run, seed: int, seconds: float = 300, share: float = 0.2) -> FakeSink:
    sink = FakeSink()
    st.stream_days(
        sink,
        str(run.landing),
        PLATFORM,
        [DAY],
        speed=0,
        seed=seed,
        shuffle_seconds=seconds,
        shuffle_share=share,
    )
    return sink


def test_shuffle_is_reproducible_from_the_seed(run: Run):
    a, b, c = shuffled(run, 42), shuffled(run, 42), shuffled(run, 7)
    assert [m.value for m in a.messages] == [m.value for m in b.messages]
    assert [m.value for m in a.messages] != [m.value for m in c.messages]


def test_shuffle_delays_a_share_of_events_by_at_most_s_and_loses_none(run: Run):
    plain, _ = replay(run, [DAY])
    sink = shuffled(run, 42, seconds=300, share=0.2)

    def without_seq(values: list[dict]) -> Counter:
        drop = "_event_seq"
        return Counter(json.dumps({k: x for k, x in v.items() if k != drop}) for v in values)

    assert without_seq(sink.values) == without_seq(plain.values)
    assert [v["_event_seq"] for v in sink.values] == list(range(len(sink.values)))
    delays = [
        m.release_us - max(int(ts(v["updated_at"]).timestamp() * 1e6), MIDNIGHT_US)
        for m, v in zip(sink.messages, sink.values, strict=True)
    ]
    assert all(0 <= d <= 300_000_000 for d in delays)
    share = sum(d > 0 for d in delays) / len(delays)
    assert 0.1 < share < 0.3
    # Delayed events now arrive after events that happened after them: late, as intended.
    times = [ts(v["updated_at"]) for v in sink.values]
    assert any(later < earlier for earlier, later in zip(times, times[1:], strict=False))
    assert [m.release_us for m in sink.messages] == sorted(m.release_us for m in sink.messages)


def test_a_day_shuffles_the_same_alone_or_in_a_range(run: Run):
    alone = shuffled(run, 42)
    sink = FakeSink()
    st.stream_days(
        sink,
        str(run.landing),
        PLATFORM,
        [date(2026, 10, 14), DAY],
        speed=0,
        seed=42,
        shuffle_seconds=300,
        shuffle_share=0.2,
    )
    day = DAY.isoformat()
    in_range = [m.value for m in sink.messages if json.loads(m.value)["_landing_date"] == day]
    assert in_range == [m.value for m in alone.messages]


# ---------------------------------------------------------------- the command


def test_cli_create_only_creates_the_topic_and_publishes_nothing(monkeypatch):
    sinks: list[FakeSink] = []

    def fake_sink(*_args) -> FakeSink:
        sinks.append(FakeSink())
        return sinks[-1]

    monkeypatch.setattr(st, "KafkaSink", fake_sink)
    args = ["stream", "--bootstrap", "b:9098", "--create-only"]
    result = CliRunner().invoke(cli.app, [*args, "--schema-version-id", str(uuid.UUID(int=1))])
    assert result.exit_code == 0, result.output
    assert sinks[0].topics == {st.TOPICS["avro"]: 6}  # Avro (v2) is the default (ADR 0041)
    assert sinks[0].sent == []
    assert "created" in result.output


def test_cli_replays_a_day(monkeypatch, run: Run):
    sink = FakeSink()
    monkeypatch.setattr(st, "KafkaSink", lambda *_a: sink)
    args = ["stream", "--bootstrap", "b:9098", "--from", str(DAY), "--to", "2026-10-16"]
    args += ["--landing", str(run.landing), "--speed", "0", "--format", "json"]
    result = CliRunner().invoke(cli.app, args)
    assert result.exit_code == 0, result.output
    assert set(sink.topics) == {st.DEFAULT_TOPIC} and len(sink.sent) > 0
    assert f"{len(sink.sent):,}/{len(sink.sent):,} delivered" in result.output


def test_cli_refuses_without_a_bootstrap_or_a_day():
    assert CliRunner().invoke(cli.app, ["stream", "--bootstrap", "none"]).exit_code == 2
    assert CliRunner().invoke(cli.app, ["stream", "--bootstrap", "b:9098"]).exit_code == 2


def test_kafka_sink_creates_the_topic_with_unlimited_retention(monkeypatch):
    """Event-time timestamps are old; 7-day retention would delete a replayed day at once."""
    import confluent_kafka.admin as admin

    created = []

    class FakeFuture:
        def result(self, timeout: float) -> None:
            return None

    class FakeAdmin:
        def __init__(self, _config: dict) -> None:
            pass

        def poll(self, _timeout: float) -> int:
            return 0

        def create_topics(self, topics: list) -> dict:
            created.extend(topics)
            return {t.topic: FakeFuture() for t in topics}

    monkeypatch.setattr(admin, "AdminClient", FakeAdmin)
    sink = st.KafkaSink("127.0.0.1:1", auth="plaintext")  # no connection until a send
    assert sink.ensure_topic("lhs.test.v1", 6) == "created"
    (topic,) = created
    assert (topic.topic, topic.num_partitions) == ("lhs.test.v1", 6)
    assert topic.config == {"retention.ms": "-1"}


# ---------------------------------------------------------------- Pub/Sub (phase 5, D4)

PROJECT = "lhs-test"
SCHEMA_ID = f"projects/{PROJECT}/schemas/lhs.transactions.v2"


REPLAY_ID = "00000000-0000-4000-8000-000000000001"


class FakeFuture:
    def __init__(self, error: Exception | None = None, done: bool = True) -> None:
        self.error, self.done = error, done

    def exception(self, timeout: float) -> Exception | None:
        if not self.done:
            raise TimeoutError
        return self.error


class FakePublisher:
    """The two PublisherClient calls PubSubSink makes, with no network."""

    def __init__(self, encoding: str = "BINARY", schema: str = SCHEMA_ID) -> None:
        from types import SimpleNamespace

        self.topic = SimpleNamespace(
            schema_settings=SimpleNamespace(schema=schema, encoding=encoding)
        )
        self.published: list[tuple[str, bytes, dict[str, str]]] = []
        self.futures: list[FakeFuture] = []

    def get_topic(self, request: dict) -> object:
        return self.topic

    def publish(self, topic: str, data: bytes, **attrs: str) -> FakeFuture:
        self.published.append((topic, data, attrs))
        self.futures.append(FakeFuture())
        return self.futures[-1]


class FakeSchemas:
    def __init__(self, definition: str) -> None:
        self.definition = definition

    def get_schema(self, request: dict) -> object:
        from types import SimpleNamespace

        assert request["name"] == SCHEMA_ID
        return SimpleNamespace(definition=self.definition, revision_id="abc123")


def pubsub_sink(
    definition: str | None = None, **publisher_kw
) -> tuple[st.PubSubSink, FakePublisher]:
    from expense_sim import avro
    from expense_sim.config import load_spec

    spec = load_spec()
    schema_json = avro.avro_schema_json(spec, PLATFORM)
    publisher = FakePublisher(**publisher_kw)
    sink = st.PubSubSink(
        PROJECT, schema_json, REPLAY_ID, publisher, FakeSchemas(definition or schema_json)
    )
    return sink, publisher


def test_pubsub_messages_are_the_kafka_bodies_without_the_registry_header(run: Run):
    """Same records as v2 on Kafka, unframed; the transaction id travels as an attribute."""
    from expense_sim import avro
    from expense_sim.config import load_spec

    schema_json = avro.avro_schema_json(load_spec(), PLATFORM)
    sink, publisher = pubsub_sink()
    st.stream_days(
        sink,
        str(run.landing),
        PLATFORM,
        [DAY],
        topic=st.PUBSUB_TOPIC,
        speed=0,
        encoder=avro.AvroEncoder(schema_json, None),
    )
    kafka, _ = replay(run, [DAY], encoder=avro.AvroEncoder(schema_json, uuid.UUID(int=7)))
    assert [data for _, data, _ in publisher.published] == [
        avro.unframe(m.value)[1] for m in kafka.messages
    ]
    assert {t for t, _, _ in publisher.published} == {f"projects/{PROJECT}/topics/lhs-transactions"}
    for _, data, attrs in publisher.published[:50]:
        record = avro.decode_plain(schema_json, data)
        stamp = record["updated_at"]
        epoch = datetime(1970, 1, 1, tzinfo=stamp.tzinfo) if stamp else None
        event_time = (stamp - epoch) // timedelta(milliseconds=1) if stamp else None
        assert attrs == {
            "transaction_id": record["id"],
            "replay_id": REPLAY_ID,
            "event_time": attrs["event_time"] if stamp is None else str(event_time),
        }
        assert record["_landing_date"] == DAY


def test_event_time_is_kafkas_timestamp_or_the_release_time():
    """Every Pub/Sub message needs `event_time` (ADR 0053): updated_at in ms, as Kafka's message
    timestamp; a row without updated_at gets its release time, never nothing."""
    with_time = st.Message(b"k", b"v", 1_765_065_600_123, 1_765_065_600_123_456)
    without = st.Message(b"k", b"v", None, 1_765_065_600_000_000)
    assert st.event_time_ms(with_time) == 1_765_065_600_123
    assert st.event_time_ms(without) == 1_765_065_600_000


def test_pubsub_sink_checks_the_topic_terraform_made():
    sink, _ = pubsub_sink()
    assert sink.ensure_topic(st.PUBSUB_TOPIC, 6).startswith("exists, schema lhs.transactions.v2")
    with pytest.raises(RuntimeError, match="not this producer's contract"):
        pubsub_sink(definition='{"type": "record", "name": "Old", "fields": []}')[0].ensure_topic(
            st.PUBSUB_TOPIC, 6
        )
    with pytest.raises(RuntimeError, match="expected BINARY"):
        pubsub_sink(encoding="JSON")[0].ensure_topic(st.PUBSUB_TOPIC, 6)
    with pytest.raises(RuntimeError, match="has no schema"):
        pubsub_sink(schema="")[0].ensure_topic(st.PUBSUB_TOPIC, 6)


def test_pubsub_flush_reports_refused_and_unfinished_publishes():
    sink, publisher = pubsub_sink()
    message = st.Message(b"t1", b"body", 0, 0)
    for _ in range(3):
        sink.produce(st.PUBSUB_TOPIC, message)
    publisher.futures[0].error = ValueError("400 INVALID_ARGUMENT: does not match the schema")
    publisher.futures[1].done = False
    assert sink.flush(0.1) == 1
    assert sink.failures == ["400 INVALID_ARGUMENT: does not match the schema"]


def test_cli_pubsub_replays_a_day_as_plain_avro(monkeypatch, run: Run):
    made: list[st.PubSubSink] = []
    real = st.PubSubSink

    def fake(project: str, schema_json: str, replay_id: str) -> st.PubSubSink:
        publisher = FakePublisher()
        made.append(real(project, schema_json, replay_id, publisher, FakeSchemas(schema_json)))
        made[-1].fake = publisher  # type: ignore[attr-defined]
        return made[-1]

    monkeypatch.setattr(st, "PubSubSink", fake)
    monkeypatch.setattr(st, "KafkaSink", lambda *_a: pytest.fail("no Kafka on --sink pubsub"))
    args = ["stream", "--sink", "pubsub", "--project", PROJECT, "--from", str(DAY)]
    result = CliRunner().invoke(cli.app, [*args, "--landing", str(run.landing), "--speed", "0"])
    assert result.exit_code == 0, result.output
    published = made[0].fake.published  # type: ignore[attr-defined]
    assert len(published) == landing_day(run, DAY).height
    assert "lhs-transactions: exists" in result.output
    # One run, one replay_id on every message, and a fresh one per run.
    assert {attrs["replay_id"] for *_, attrs in published} == {made[0].replay_id}
    again = CliRunner().invoke(cli.app, [*args, "--landing", str(run.landing), "--speed", "0"])
    assert again.exit_code == 0, again.output
    assert made[1].replay_id != made[0].replay_id
    assert f"replay_id {made[0].replay_id}" in result.output


def test_cli_pubsub_refuses_json_and_a_missing_project(monkeypatch):
    monkeypatch.delenv("LHS_GCP_PROJECT", raising=False)
    base = ["stream", "--sink", "pubsub", "--create-only"]
    assert (
        CliRunner().invoke(cli.app, [*base, "--project", PROJECT, "--format", "json"]).exit_code
        == 2
    )
    assert CliRunner().invoke(cli.app, [*base, "--project", ""]).exit_code == 2
    assert CliRunner().invoke(cli.app, ["stream", "--sink", "sqs", "--create-only"]).exit_code == 2
