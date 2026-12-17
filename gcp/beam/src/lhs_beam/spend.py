"""`spend_by_minute` in Beam (phase 5 slice 5, ADR 0053): the same aggregate as `lhs_stream`'s.

The Spark job (spark/src/lhs_stream/job.py, ADRs 0031, 0034) defines it; this mirrors it:

- **What counts:** a message that decodes, with a `_landing_date` and an `updated_at` (Spark's
  `_valid()`: parsed, event time present). A message that doesn't decode is counted by a metric
  (`parse_errors`) and left out, as Spark leaves `_parse_error` rows out of the aggregate. The
  topic's schema refuses such messages at publish (ADR 0051), so on this path it is a guard.
- **The key:** `account_id`, the one-minute window of `updated_at` (event time), `status`.
  Nulls are values: a null account or status is its own key, as Spark's null-safe MERGE has it.
- **The measures:** `events` is the number of messages, `amount` the sum of `amount` with nulls
  ignored and 0 when every one is null (Spark's `coalesce(sum(amount), 0)`). Signed: a refund is
  a negative amount (platforms.yml), so the sum is net spend per status, as in Spark.
- **Windows:** fixed, one minute, aligned to the epoch: `FixedWindows(60)` starts at
  `N * 60 s`, exactly Spark's `date_trunc('minute', updated_at)`.
- **Late data is counted, never dropped silently:** the window fires once when the watermark
  passes its end (the on-time pane: `events`, `amount`), then once more for each later element
  (`late_events`, `late_amount`), discarding, so each late pane holds only what is new. Summed
  per key, the panes are Spark's one row: `events + late_events` is every valid message of the
  window (ADR 0034's identity). Beam has to bound lateness where Spark doesn't: `ALLOWED_LATENESS`.

What differs, and why it is the engines and not the definition (ADR 0053):

- **The watermark.** Spark's job keeps its own: the latest `updated_at` seen minus 10 minutes,
  judged per micro-batch, because Kafka can't say what is still unread. Dataflow's Pub/Sub source
  computes the watermark from the event times still in the subscription's backlog (the
  `event_time` attribute and its tracking subscription), so Beam has no delay constant to set.
  Which events are on time and which late therefore depends on the engine and on arrival order in
  both engines; their sum does not. That sum is what `gcp beam-check` compares.
- **Open windows.** Spark leaves the last ten minutes of a replay open (no row). Draining a
  Dataflow job moves its watermark to infinity and fires every window, so Beam has those rows.
- **One row per pane, not one per key.** A streaming BigQuery sink appends; Spark's MERGE adds
  late events into the same row. The check sums the panes.
"""

from __future__ import annotations

import io
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import apache_beam as beam
import fastavro
from apache_beam.transforms import trigger, window
from apache_beam.utils.timestamp import Duration, Timestamp
from apache_beam.utils.windowed_value import PaneInfoTiming

WINDOW_SECONDS = 60
# Spark's job never drops a late event. Beam must name a bound: after it a window's state is
# gone and a later element is dropped (Dataflow counts it as dropped due to lateness). A year
# covers any replay of a past day (they publish days weeks old, ADR 0030) and every late landing
# row (1-5 days, ADR 0008). On a live stream the state per closed window would argue for days.
ALLOWED_LATENESS = timedelta(days=365)
EVENT_TIME_ATTRIBUTE = "event_time"  # ms since the epoch, Kafka's message timestamp (ADR 0030)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_log = logging.getLogger(__name__)


# ---------------------------------------------------------------- decoding


def parse_schema(schema_json: str) -> Any:
    return fastavro.parse_schema(json.loads(schema_json))


def decode(data: bytes, parsed_schema: Any) -> dict[str, Any]:
    """Plain Avro binary of the contract (no registry header: Pub/Sub's encoding, ADR 0051).
    Raises on anything else: bytes left over, or too few."""
    buf = io.BytesIO(data)
    record = fastavro.schemaless_reader(buf, parsed_schema, None)
    if buf.tell() != len(data):
        raise ValueError(f"{len(data) - buf.tell()} bytes after the record")
    return record


def micros(ts: datetime) -> int:
    """Exact microseconds since the epoch (fastavro gives timestamp-micros as aware UTC)."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return (ts - _EPOCH) // timedelta(microseconds=1)


class Decode(beam.DoFn):
    """Message bytes to (key, amount), stamped with `updated_at`; anything else is counted.

    The element is re-stamped from the body, not left at the attribute's value: the attribute
    (milliseconds) drives the source's watermark, the body (microseconds) is the event time, so
    a window is decided by exactly the value Spark uses."""

    def __init__(self, schema_json: str):
        self.schema_json = schema_json
        self.parse_errors = beam.metrics.Metrics.counter("lhs_spend", "parse_errors")
        self.no_event_time = beam.metrics.Metrics.counter("lhs_spend", "no_event_time")
        self.valid = beam.metrics.Metrics.counter("lhs_spend", "valid_events")

    def setup(self) -> None:
        self._schema = parse_schema(self.schema_json)

    def process(self, data: bytes):
        try:
            record = decode(data, self._schema)
            if record.get("_landing_date") is None:
                raise ValueError("no _landing_date")
        except Exception as e:  # noqa: BLE001 - any decode failure is a parse error, as in Spark
            self.parse_errors.inc()
            _log.warning("lhs_spend parse error: %s", e)
            return
        updated_at = record.get("updated_at")
        if updated_at is None:
            self.no_event_time.inc()
            return
        self.valid.inc()
        key = (record.get("account_id"), record.get("status"))
        yield window.TimestampedValue(
            (key, record.get("amount")), Timestamp(micros=micros(updated_at))
        )


# ---------------------------------------------------------------- the aggregate


@dataclass(frozen=True)
class Spend:
    events: int
    amount: Decimal


class SpendFn(beam.CombineFn):
    """Count every message; sum non-null amounts exactly (Decimal), 0 when none."""

    def create_accumulator(self) -> tuple[int, Decimal]:
        return 0, Decimal(0)

    def add_input(self, acc: tuple[int, Decimal], amount: Decimal | None) -> tuple[int, Decimal]:
        n, total = acc
        return n + 1, total if amount is None else total + amount

    def merge_accumulators(self, accs) -> tuple[int, Decimal]:
        n, total = 0, Decimal(0)
        for a, b in accs:
            n, total = n + a, total + b
        return n, total

    def extract_output(self, acc: tuple[int, Decimal]) -> Spend:
        return Spend(acc[0], acc[1])


def _rfc3339(ts: Timestamp) -> str:
    return ts.to_utc_datetime(has_tz=True).isoformat()


class ToRow(beam.DoFn):
    """One pane of one key to one output row: the on-time pane fills `events` and `amount`, a
    late pane `late_events` and `late_amount` (the columns of Spark's table)."""

    def __init__(self, job_name: str):
        self.job_name = job_name

    def process(
        self,
        element,
        win=beam.DoFn.WindowParam,
        pane=beam.DoFn.PaneInfoParam,
    ):
        (account_id, status), spend = element
        late = pane.timing == PaneInfoTiming.LATE
        zero = Decimal(0)
        yield {
            "account_id": account_id,
            "window_start": _rfc3339(win.start),
            "window_end": _rfc3339(win.end),
            "status": status,
            "events": 0 if late else spend.events,
            "amount": str(zero if late else spend.amount),
            "late_events": spend.events if late else 0,
            "late_amount": str(spend.amount if late else zero),
            "pane_index": pane.index,
            "pane_timing": PaneInfoTiming.to_string(pane.timing),
            "_job_name": self.job_name,
            "_written_at": datetime.now(UTC).isoformat(),
        }


class SpendByMinute(beam.PTransform):
    """Message bytes in, `spend_by_minute` pane rows out. No I/O: the tests feed it a
    TestStream, `pipeline.run` a Pub/Sub subscription."""

    def __init__(self, schema_json: str, job_name: str):
        super().__init__()
        self.schema_json = schema_json
        self.job_name = job_name

    def expand(self, messages):
        return (
            messages
            | "Decode" >> beam.ParDo(Decode(self.schema_json))
            | "Window"
            >> beam.WindowInto(
                window.FixedWindows(WINDOW_SECONDS),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.DISCARDING,
                allowed_lateness=Duration(seconds=int(ALLOWED_LATENESS.total_seconds())),
            )
            | "Spend" >> beam.CombinePerKey(SpendFn())
            | "ToRow" >> beam.ParDo(ToRow(self.job_name))
        )
