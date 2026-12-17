"""The Beam aggregate on the DirectRunner over a fixed set of messages (D9): no network, no
credentials. A TestStream sets the watermark by hand, so on-time and late panes are both seen."""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime
from decimal import Decimal

import apache_beam as beam
import fastavro
import pytest
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_stream import TestStream
from apache_beam.utils.timestamp import Timestamp

from lhs_beam import contract
from lhs_beam.spend import SpendByMinute, decode, micros, parse_schema

TestStream.__test__ = False  # a Beam transform, not a pytest class

SCHEMA = contract.schema_json()
PARSED = parse_schema(SCHEMA)
DAY = date(2026, 12, 7)


def at(hms: str) -> datetime:
    return datetime.fromisoformat(f"2026-12-07T{hms}+00:00")


def message(
    updated_at: datetime | None,
    account_id: str | None = "a1",
    status: str | None = "cleared",
    amount: str | None = "1.00",
    landing: date | None = DAY,
) -> bytes:
    record = {f["name"]: None for f in json.loads(SCHEMA)["fields"]}
    record.update(
        id="t",
        account_id=account_id,
        status=status,
        amount=None if amount is None else Decimal(amount),
        updated_at=updated_at,
        _landing_date=landing,
        _event_seq=0,
    )
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, PARSED, record)
    return buf.getvalue()


def stamp(ts: datetime) -> Timestamp:
    return Timestamp(micros=micros(ts))


# The DirectRunner pickles every function, so a closure over a local list would fill a copy.
# A module-level list is pickled by reference: the pipeline runs in this process.
_SEEN: list[dict] = []


def _collect(row: dict) -> None:
    _SEEN.append(row)


def run(stream: TestStream) -> tuple[list[dict], beam.runners.runner.PipelineResult]:
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    _SEEN.clear()
    p = beam.Pipeline(options=options)
    _ = p | stream | SpendByMinute(SCHEMA, "test-job") | beam.Map(_collect)
    result = p.run()
    result.wait_until_finish()
    return list(_SEEN), result


def key(r: dict) -> tuple:
    return (r["account_id"], r["window_start"], r["status"], r["pane_timing"], r["pane_index"])


def counter(result, name: str) -> int:
    found = result.metrics().query(MetricsFilter().with_name(name))["counters"]
    return sum(c.attempted for c in found)


def test_decode_round_trip():
    data = message(at("10:00:05.123456"), amount="-12.50")
    r = decode(data, PARSED)
    assert r["amount"] == Decimal("-12.50")
    assert r["updated_at"] == at("10:00:05.123456")
    assert r["_landing_date"] == DAY


def test_decode_refuses_trailing_bytes():
    with pytest.raises(ValueError, match="after the record"):
        decode(message(at("10:00:00")) + b"\x00", PARSED)


def test_micros_is_exact():
    assert micros(datetime(1970, 1, 1, 0, 0, 0, 1, tzinfo=UTC)) == 1
    assert micros(at("10:00:59.999999")) % 60_000_000 == 59_999_999


def test_on_time_late_nulls_and_parse_errors():
    on_time = [
        message(at("10:00:05"), amount="10.00"),
        message(at("10:00:59.999999"), amount="2.50"),  # same window: [10:00, 10:01)
        message(at("10:01:00"), amount="-12.50"),  # next window; a refund is negative spend
        message(at("10:00:30"), account_id="a2", status=None, amount=None),  # null status, amount
        message(at("10:00:30"), account_id=None, status="pending", amount="1.00"),
        message(None),  # no event time: left out, as Spark's _valid() leaves it out
        b"not avro at all",  # a parse error
        message(at("10:00:10"), landing=None),  # no _landing_date: a parse error, as in Spark
    ]
    stream = (
        TestStream()
        .advance_watermark_to(stamp(at("10:00:00")))
        .add_elements(on_time)
        .advance_watermark_to(stamp(at("10:05:00")))  # closes 10:00 and 10:01
        .add_elements([message(at("10:00:20"), amount="7.00")])  # late for 10:00
        .advance_processing_time(5)
        .add_elements([message(at("10:00:40"), amount="0.25")])  # late again: a second late pane
        .advance_watermark_to_infinity()
    )
    rows, result = run(stream)

    got = {key(r): r for r in rows}
    w0, w1 = "2026-12-07T10:00:00+00:00", "2026-12-07T10:01:00+00:00"
    on = got[("a1", w0, "cleared", "ON_TIME", 0)]
    assert (on["events"], on["amount"], on["late_events"], on["late_amount"]) == (
        2,
        "12.50",
        0,
        "0",
    )
    assert on["window_end"] == w1 and on["_job_name"] == "test-job"
    late = sorted(
        (r for k, r in got.items() if k[:3] == ("a1", w0, "cleared") and k[3] == "LATE"),
        key=lambda r: r["pane_index"],
    )
    assert [(r["late_events"], r["late_amount"], r["events"]) for r in late] == [
        (1, "7.00", 0),
        (1, "0.25", 0),
    ]
    assert [r["pane_index"] for r in late] == [1, 2]
    assert got[("a1", w1, "cleared", "ON_TIME", 0)]["amount"] == "-12.50"
    assert got[("a2", w0, None, "ON_TIME", 0)]["events"] == 1
    assert got[("a2", w0, None, "ON_TIME", 0)]["amount"] == "0"
    assert got[(None, w0, "pending", "ON_TIME", 0)]["amount"] == "1.00"
    assert len(rows) == 6

    assert counter(result, "parse_errors") == 2
    assert counter(result, "no_event_time") == 1
    # The streaming DirectRunner reports the metrics of the first batch only (seen with Beam
    # 2.78.0): its 5 valid messages; the two late ones are in the rows above.
    assert counter(result, "valid_events") == 5


def test_panes_sum_to_every_valid_event():
    """ADR 0034's identity, the one `gcp beam-check` relies on: summed per key, the panes are
    every valid message of the window, however the watermark split them."""
    times = ["10:00:01", "10:00:02", "10:02:00", "10:00:03", "10:02:30", "10:03:59"]
    amounts = ["1.10", "2.20", "3.30", "-4.40", "5.50", "6.60"]
    msgs = [message(at(t), amount=a) for t, a in zip(times, amounts, strict=True)]
    stream = (
        TestStream()
        .advance_watermark_to(stamp(at("10:00:00")))
        .add_elements(msgs[:3])
        .advance_watermark_to(stamp(at("10:03:00")))
        .add_elements(msgs[3:])  # 10:00:03 and 10:02:30 late, 10:03:59 on time
        .advance_watermark_to_infinity()
    )
    rows, _ = run(stream)
    totals: dict[str, tuple[int, Decimal]] = {}
    for r in rows:
        n, a = totals.get(r["window_start"], (0, Decimal(0)))
        totals[r["window_start"]] = (
            n + r["events"] + r["late_events"],
            a + Decimal(r["amount"]) + Decimal(r["late_amount"]),
        )
    assert totals == {
        "2026-12-07T10:00:00+00:00": (3, Decimal("-1.10")),
        "2026-12-07T10:02:00+00:00": (2, Decimal("8.80")),
        "2026-12-07T10:03:00+00:00": (1, Decimal("6.60")),
    }
    assert sum(r["late_events"] for r in rows) == 2
